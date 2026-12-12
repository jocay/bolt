//! 跨平台进程树管理与取消控制:
//! - Unix:子进程放入独立进程组(`setpgid(0, 0)`),按 `-pid` 发送 `SIGKILL` 整树终止。
//! - Windows:创建带 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Win32 Job Object 并绑定子进程,
//!   取消/超时调用 `TerminateJobObject` 立即清理整棵进程树;即使本进程异常崩溃,内核关闭句柄时也会自动清理全部子进程。

use std::io;
use std::process::{Child, Command, ExitStatus};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::util::lock;

#[cfg(unix)]
use std::os::unix::process::CommandExt;

#[cfg(windows)]
mod win {
    use core::ffi::c_void;

    pub type Handle = *mut c_void;
    pub type CtrlHandler = unsafe extern "system" fn(u32) -> i32;

    pub const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: u32 = 9;
    pub const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x0000_2000;

    #[repr(C)]
    #[derive(Default)]
    pub struct JobObjectBasicLimitInformation {
        pub per_process_user_time_limit: i64,
        pub per_job_user_time_limit: i64,
        pub limit_flags: u32,
        pub minimum_working_set_size: usize,
        pub maximum_working_set_size: usize,
        pub active_process_limit: u32,
        pub affinity: usize,
        pub priority_class: u32,
        pub scheduling_class: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    pub struct IoCounters {
        pub read_operation_count: u64,
        pub write_operation_count: u64,
        pub other_operation_count: u64,
        pub read_transfer_count: u64,
        pub write_transfer_count: u64,
        pub other_transfer_count: u64,
    }

    #[repr(C)]
    #[derive(Default)]
    pub struct JobObjectExtendedLimitInformation {
        pub basic_limit_information: JobObjectBasicLimitInformation,
        pub io_info: IoCounters,
        pub process_memory_limit: usize,
        pub job_memory_limit: usize,
        pub peak_process_memory_used: usize,
        pub peak_job_memory_used: usize,
    }

    // 编译期校验 Win32 结构体 ABI 大小(x64 = 144, x86 = 112)
    #[cfg(target_pointer_width = "64")]
    const _: () = assert!(std::mem::size_of::<JobObjectExtendedLimitInformation>() == 144);
    #[cfg(target_pointer_width = "32")]
    const _: () = assert!(std::mem::size_of::<JobObjectExtendedLimitInformation>() == 112);

    #[link(name = "kernel32")]
    extern "system" {
        pub fn SetConsoleCtrlHandler(handler: Option<CtrlHandler>, add: i32) -> i32;
        pub fn CreateJobObjectW(attrs: *mut c_void, name: *const u16) -> Handle;
        pub fn SetInformationJobObject(job: Handle, class: u32, info: *const c_void, len: u32) -> i32;
        pub fn AssignProcessToJobObject(job: Handle, process: Handle) -> i32;
        pub fn TerminateJobObject(job: Handle, exit_code: u32) -> i32;
        pub fn CloseHandle(handle: Handle) -> i32;
    }
}

#[cfg(windows)]
pub(crate) fn install_console_ctrl_handler(handler: unsafe extern "system" fn(u32) -> i32) {
    unsafe {
        win::SetConsoleCtrlHandler(Some(handler), 1);
    }
}

#[cfg(windows)]
struct JobObject {
    handle: Mutex<Option<win::Handle>>,
}

#[cfg(windows)]
unsafe impl Send for JobObject {}
#[cfg(windows)]
unsafe impl Sync for JobObject {}

#[cfg(windows)]
impl JobObject {
    /// 创建带 KILL_ON_JOB_CLOSE 的匿名 Job Object
    fn new() -> Option<Self> {
        let handle = unsafe { win::CreateJobObjectW(std::ptr::null_mut(), std::ptr::null()) };
        if handle.is_null() {
            return None;
        }
        let mut info = win::JobObjectExtendedLimitInformation::default();
        info.basic_limit_information.limit_flags = win::JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            win::SetInformationJobObject(
                handle,
                win::JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                (&info as *const win::JobObjectExtendedLimitInformation).cast(),
                std::mem::size_of::<win::JobObjectExtendedLimitInformation>() as u32,
            )
        };
        if ok == 0 {
            unsafe {
                win::CloseHandle(handle);
            }
            return None;
        }
        Some(Self {
            handle: Mutex::new(Some(handle)),
        })
    }

    fn assign(&self, child: &Child) -> bool {
        use std::os::windows::io::AsRawHandle;
        let g = lock(&self.handle);
        let Some(job) = *g else { return false };
        unsafe { win::AssignProcessToJobObject(job, child.as_raw_handle()) != 0 }
    }

    fn terminate(&self) {
        let g = lock(&self.handle);
        if let Some(job) = *g {
            unsafe {
                win::TerminateJobObject(job, 1);
            }
        }
    }
}

#[cfg(windows)]
impl Drop for JobObject {
    fn drop(&mut self) {
        if let Some(job) = self.handle.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            unsafe {
                win::CloseHandle(job);
            }
        }
    }
}

/// 跨平台进程树句柄:Unix 持有进程组主 pid;Windows 持有 Job Object(极端旧环境无法绑定时回退到 taskkill)
#[derive(Clone)]
pub(crate) struct ProcessTree {
    pid: u32,
    #[cfg(windows)]
    job: Option<Arc<JobObject>>,
}

impl ProcessTree {
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            pid: 0,
            #[cfg(windows)]
            job: None,
        }
    }

    pub(crate) fn pid(&self) -> u32 {
        self.pid
    }

    /// 终止整棵进程树
    pub(crate) fn kill(&self) {
        #[cfg(unix)]
        {
            if self.pid != 0 {
                unsafe {
                    libc::kill(-(self.pid as i32), libc::SIGKILL);
                }
            }
        }
        #[cfg(windows)]
        {
            if let Some(job) = &self.job {
                job.terminate();
                return;
            }
            if self.pid != 0 {
                let _ = Command::new("taskkill")
                    .env_remove("BOLT_TOKEN")
                    .args(["/PID", &self.pid.to_string(), "/T", "/F"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status();
            }
        }
    }
}

/// 在独立进程树中启动子进程(Unix:独立进程组;Windows:绑定 KILL_ON_JOB_CLOSE Job Object)
pub(crate) fn spawn_in_tree(cmd: &mut Command) -> io::Result<(Child, ProcessTree)> {
    #[cfg(unix)]
    {
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let child = cmd.spawn()?;
        let pid = child.id();
        Ok((child, ProcessTree { pid }))
    }
    #[cfg(windows)]
    {
        // 先创建 Job Object 再启动进程,最小化 spawn 到绑定之间的时间窗口
        let job = JobObject::new();
        let child = cmd.spawn()?;
        let pid = child.id();
        let bound_job = job.filter(|j| j.assign(&child)).map(Arc::new);
        Ok((child, ProcessTree { pid, job: bound_job }))
    }
}

/// 可取消句柄:注册进程树前收到取消则标记,注册后立即补杀
#[derive(Default)]
pub(crate) struct Killable {
    target: Mutex<Option<ProcessTree>>,
    want_kill: AtomicBool,
    cancelled: AtomicBool,
}

impl Killable {
    pub(crate) fn register(&self, tree: ProcessTree) {
        let immediate = {
            let mut g = lock(&self.target);
            *g = Some(tree.clone());
            self.want_kill.load(Ordering::SeqCst)
        };
        if immediate {
            tree.kill();
        }
    }

    /// 主进程已被收割:清除引用,防止 Unix pid 复用误杀或滞留 Windows Job 句柄
    pub(crate) fn clear(&self) {
        lock(&self.target).take();
    }

    pub(crate) fn kill(&self, mark_cancelled: bool) {
        if mark_cancelled {
            self.cancelled.store(true, Ordering::SeqCst);
        }
        self.want_kill.store(true, Ordering::SeqCst);
        let target = lock(&self.target).clone();
        if let Some(t) = target {
            t.kill();
        }
    }

    pub(crate) fn is_killed(&self) -> bool {
        self.want_kill.load(Ordering::SeqCst)
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// 启动读管道或收割线程失败时,仍由持有者终止并回收刚启动的子进程。
pub(crate) struct ChildGuard {
    pub(crate) child: Child,
    pub(crate) tree: ProcessTree,
    reaped: bool,
    killable: Option<Arc<Killable>>,
}

impl ChildGuard {
    pub(crate) fn new(child: Child, tree: ProcessTree, killable: Option<Arc<Killable>>) -> Self {
        if let Some(k) = &killable {
            k.register(tree.clone());
        }
        Self {
            child,
            tree,
            reaped: false,
            killable,
        }
    }

    pub(crate) fn wait(&mut self) -> io::Result<ExitStatus> {
        let status = self.child.wait()?;
        self.reaped = true;
        if let Some(k) = self.killable.take() {
            k.clear();
        }
        Ok(status)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.reaped {
            self.tree.kill();
            let _ = self.child.kill();
            let _ = self.child.wait();
            if let Some(k) = self.killable.take() {
                k.clear();
            }
        }
    }
}

#[cfg(unix)]
pub(crate) fn exit_signal(st: &ExitStatus) -> Option<i32> {
    use std::os::unix::process::ExitStatusExt;
    st.signal()
}

#[cfg(not(unix))]
pub(crate) fn exit_signal(_st: &ExitStatus) -> Option<i32> {
    None
}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    #[test]
    fn test_windows_job_object_kills_tree() {
        let mut cmd = Command::new("cmd");
        cmd.args(["/C", "ping", "-n", "30", "127.0.0.1"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let (mut child, tree) = spawn_in_tree(&mut cmd).unwrap();
        assert!(tree.job.is_some(), "Windows 下应成功绑定 Job Object");
        let start = Instant::now();
        tree.kill();
        let status = child.wait().unwrap();
        assert!(!status.success());
        assert!(start.elapsed() < Duration::from_secs(5), "Job 终止应立即生效");
    }
}
