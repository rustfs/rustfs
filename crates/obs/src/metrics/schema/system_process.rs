// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::node_identity::SERVER_LABEL;
use crate::{MetricName, subsystems};

pub const PROCESS_PID_LABEL: &str = "process_pid";
pub const PROCESS_EXECUTABLE_NAME_LABEL: &str = "process_executable_name";
pub const DIRECTION_LABEL: &str = "direction";
pub const STATUS_LABEL: &str = "status";

const PROCESS_LABELS: &[&str] = &[SERVER_LABEL];
const PROCESS_WITH_ATTRIBUTES_LABELS: &[&str] = &[SERVER_LABEL, PROCESS_PID_LABEL, PROCESS_EXECUTABLE_NAME_LABEL];
const PROCESS_DISK_IO_LABELS: &[&str] = &[
    DIRECTION_LABEL,
    SERVER_LABEL,
    PROCESS_PID_LABEL,
    PROCESS_EXECUTABLE_NAME_LABEL,
];
const PROCESS_STATUS_LABELS: &[&str] = &[SERVER_LABEL, STATUS_LABEL];

metric_descriptors! {
    subsystems::SYSTEM_PROCESS;

    /// Number of current READ locks on this peer
    PROCESS_LOCKS_READ_TOTAL_MD = new_gauge_md(
        MetricName::ProcessLocksReadTotal,
        "Number of current READ locks on this peer",
        PROCESS_LABELS,
    );

    /// Number of current WRITE locks on this peer
    PROCESS_LOCKS_WRITE_TOTAL_MD = new_gauge_md(
        MetricName::ProcessLocksWriteTotal,
        "Number of current WRITE locks on this peer",
        PROCESS_LABELS,
    );

    /// Total user and system CPU time spent in seconds
    PROCESS_CPU_TOTAL_SECONDS_MD = new_counter_md(
        MetricName::ProcessCPUTotalSeconds,
        "Total user and system CPU time spent in seconds",
        PROCESS_LABELS,
    );

    /// Total number of go routines running
    PROCESS_GO_ROUTINE_TOTAL_MD = new_gauge_md(
        MetricName::ProcessGoRoutineTotal,
        "Total number of go routines running",
        PROCESS_LABELS,
    );

    /// Total bytes read by the process from the underlying storage system including cache
    PROCESS_IO_RCHAR_BYTES_MD = new_counter_md(
        MetricName::ProcessIORCharBytes,
        "Total bytes read by the process from the underlying storage system including cache, /proc/[pid]/io rchar",
        PROCESS_LABELS,
    );

    /// Total bytes read by the process from the underlying storage system
    PROCESS_IO_READ_BYTES_MD = new_counter_md(
        MetricName::ProcessIOReadBytes,
        "Total bytes read by the process from the underlying storage system, /proc/[pid]/io read_bytes",
        PROCESS_LABELS,
    );

    /// Total bytes written by the process to the underlying storage system including page cache
    PROCESS_IO_WCHAR_BYTES_MD = new_counter_md(
        MetricName::ProcessIOWCharBytes,
        "Total bytes written by the process to the underlying storage system including page cache, /proc/[pid]/io wchar",
        PROCESS_LABELS,
    );

    /// Total bytes written by the process to the underlying storage system
    PROCESS_IO_WRITE_BYTES_MD = new_counter_md(
        MetricName::ProcessIOWriteBytes,
        "Total bytes written by the process to the underlying storage system, /proc/[pid]/io write_bytes",
        PROCESS_LABELS,
    );

    /// Start time for RustFS process in seconds since Unix epoch
    PROCESS_START_TIME_SECONDS_MD = new_gauge_md(
        MetricName::ProcessStartTimeSeconds,
        "Start time for RustFS process in seconds since Unix epoch",
        PROCESS_LABELS,
    );

    /// Uptime for RustFS process in seconds
    PROCESS_UPTIME_SECONDS_MD = new_gauge_md(
        MetricName::ProcessUptimeSeconds,
        "Uptime for RustFS process in seconds",
        PROCESS_LABELS,
    );

    /// Limit on total number of open file descriptors for the RustFS Server process
    PROCESS_FILE_DESCRIPTOR_LIMIT_TOTAL_MD = new_gauge_md(
        MetricName::ProcessFileDescriptorLimitTotal,
        "Limit on total number of open file descriptors for the RustFS Server process",
        PROCESS_LABELS,
    );

    /// Total number of open file descriptors by the RustFS Server process
    PROCESS_FILE_DESCRIPTOR_OPEN_TOTAL_MD = new_gauge_md(
        MetricName::ProcessFileDescriptorOpenTotal,
        "Total number of open file descriptors by the RustFS Server process",
        PROCESS_LABELS,
    );

    /// Total read SysCalls to the kernel
    PROCESS_SYSCALL_READ_TOTAL_MD = new_counter_md(
        MetricName::ProcessSyscallReadTotal,
        "Total read SysCalls to the kernel. /proc/[pid]/io syscr",
        PROCESS_LABELS,
    );

    /// Total write SysCalls to the kernel
    PROCESS_SYSCALL_WRITE_TOTAL_MD = new_counter_md(
        MetricName::ProcessSyscallWriteTotal,
        "Total write SysCalls to the kernel. /proc/[pid]/io syscw",
        PROCESS_LABELS,
    );

    /// Resident memory size in bytes
    PROCESS_RESIDENT_MEMORY_BYTES_MD = new_gauge_md(
        MetricName::ProcessResidentMemoryBytes,
        "Resident memory size in bytes",
        PROCESS_LABELS,
    );

    /// Virtual memory size in bytes
    PROCESS_VIRTUAL_MEMORY_BYTES_MD = new_gauge_md(
        MetricName::ProcessVirtualMemoryBytes,
        "Virtual memory size in bytes",
        PROCESS_LABELS,
    );

    /// Maximum virtual memory size in bytes
    PROCESS_VIRTUAL_MEMORY_MAX_BYTES_MD = new_gauge_md(
        MetricName::ProcessVirtualMemoryMaxBytes,
        "Maximum virtual memory size in bytes",
        PROCESS_LABELS,
    );
}

// ============================================================================
// Process-level system monitoring metrics (migrated from rustfs-obs::system)
// ============================================================================

metric_descriptors! {
    subsystems::SYSTEM_PROCESS;

    /// Process CPU usage percentage (0-100)
    PROCESS_CPU_USAGE_MD = new_gauge_md(
        MetricName::ProcessCPUUsage,
        "The percentage of CPU in use by the process",
        PROCESS_WITH_ATTRIBUTES_LABELS,
    );

    /// Process CPU utilization percentage (considering multiple cores)
    PROCESS_CPU_UTILIZATION_MD = new_gauge_md(
        MetricName::ProcessCPUUtilization,
        "The amount of CPU in use by the process (considering multiple cores)",
        PROCESS_WITH_ATTRIBUTES_LABELS,
    );

    /// Process disk I/O bytes
    PROCESS_DISK_IO_MD = new_gauge_md(
        MetricName::ProcessDiskIO,
        "Disk bytes transferred by the process",
        PROCESS_DISK_IO_LABELS,
    );

    /// Process status (0: Running, 1: Sleeping, 2: Zombie, 3: Other)
    PROCESS_STATUS_MD = new_gauge_md(
        MetricName::ProcessStatus,
        "Process status (0: Running, 1: Sleeping, 2: Zombie, 3: Other)",
        PROCESS_STATUS_LABELS,
    );
}
