//! Memory pressure and load of this machine.

use crate::proto::Pressure;

pub trait Health: Send {
    /// Memory pressure and the load average of the last minute.
    fn read(&mut self) -> (Pressure, f64);
}

/// The machine this runs on.
pub struct SystemHealth;

impl Health for SystemHealth {
    fn read(&mut self) -> (Pressure, f64) {
        (pressure(), load())
    }
}

/// 0 when the system does not say.
fn load() -> f64 {
    let mut average = [0.0];
    match unsafe { libc::getloadavg(average.as_mut_ptr(), 1) } {
        1 => average[0],
        _ => 0.0,
    }
}

#[cfg(target_os = "macos")]
fn pressure() -> Pressure {
    let mut code = 0u32;
    let mut size = size_of::<u32>();
    let result = unsafe {
        libc::sysctlbyname(
            c"kern.memorystatus_vm_pressure_level".as_ptr(),
            (&raw mut code).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if result == 0 {
        pressure_from_code(code)
    } else {
        Pressure::Normal
    }
}

#[cfg(not(target_os = "macos"))]
fn pressure() -> Pressure {
    pressure_from_meminfo(&std::fs::read_to_string("/proc/meminfo").unwrap_or_default())
}

#[cfg(any(target_os = "macos", test))]
fn pressure_from_code(code: u32) -> Pressure {
    match code {
        4 => Pressure::Critical,
        2 => Pressure::Warning,
        _ => Pressure::Normal,
    }
}

/// Linux has no levels: under 1 GB available is critical. Not knowing is normal,
/// or nothing would ever start.
#[cfg(any(not(target_os = "macos"), test))]
fn pressure_from_meminfo(meminfo: &str) -> Pressure {
    const GB_IN_KB: u64 = 1024 * 1024;
    let available_kb = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))
        .and_then(|rest| rest.trim().trim_end_matches(" kB").parse::<u64>().ok());
    match available_kb {
        Some(kb) if kb < GB_IN_KB => Pressure::Critical,
        _ => Pressure::Normal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_codes_1_2_4_map_to_normal_warning_critical() {
        assert_eq!(pressure_from_code(1), Pressure::Normal);
        assert_eq!(pressure_from_code(2), Pressure::Warning);
        assert_eq!(pressure_from_code(4), Pressure::Critical);
    }

    #[test]
    fn less_than_a_gigabyte_available_is_critical() {
        let meminfo = |kb: u32| format!("MemTotal: 8000000 kB\nMemAvailable:  {kb} kB\n");
        assert_eq!(
            pressure_from_meminfo(&meminfo(1024 * 1024 - 1)),
            Pressure::Critical
        );
        assert_eq!(
            pressure_from_meminfo(&meminfo(1024 * 1024)),
            Pressure::Normal
        );
        assert_eq!(pressure_from_meminfo(""), Pressure::Normal);
    }

    #[test]
    fn real_load_is_a_number() {
        let (_, load) = SystemHealth.read();
        assert!(load.is_finite() && load >= 0.0, "{load}");
    }
}
