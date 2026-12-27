//! Memory pressure and load of this machine.

use crate::proto::Pressure;
use crate::runner::trouble::Trouble;

pub trait Health: Send {
    /// Memory pressure and the load average of the last minute.
    fn read(&mut self) -> (Pressure, f64);
}

/// The machine this runs on. What it does not say counts as calm, or nothing
/// would ever start.
#[derive(Default)]
pub struct SystemHealth {
    pressure: Trouble,
    load: Trouble,
}

impl Health for SystemHealth {
    fn read(&mut self) -> (Pressure, f64) {
        let pressure = self.pressure.unless(pressure(), || {
            "cannot read the memory pressure, taking it for normal".into()
        });
        let load = self
            .load
            .unless(load(), || "cannot read the load, taking it for none".into());
        (pressure.unwrap_or(Pressure::Normal), load.unwrap_or(0.0))
    }
}

/// For tests: always calm.
pub struct CalmHealth;

impl Health for CalmHealth {
    fn read(&mut self) -> (Pressure, f64) {
        (Pressure::Normal, 0.0)
    }
}

fn load() -> Option<f64> {
    let mut average = [0.0];
    let read = unsafe { libc::getloadavg(average.as_mut_ptr(), 1) };
    (read == 1).then_some(average[0])
}

#[cfg(target_os = "macos")]
fn pressure() -> Option<Pressure> {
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
    (result == 0).then(|| pressure_from_code(code))
}

#[cfg(not(target_os = "macos"))]
fn pressure() -> Option<Pressure> {
    pressure_from_meminfo(&std::fs::read_to_string("/proc/meminfo").ok()?)
}

#[cfg(any(target_os = "macos", test))]
fn pressure_from_code(code: u32) -> Pressure {
    match code {
        4 => Pressure::Critical,
        2 => Pressure::Warning,
        _ => Pressure::Normal,
    }
}

/// Linux has no levels: under 1 GB available is critical.
#[cfg(any(not(target_os = "macos"), test))]
fn pressure_from_meminfo(meminfo: &str) -> Option<Pressure> {
    const GB_IN_KB: u64 = 1024 * 1024;
    let available_kb = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))
        .and_then(|rest| rest.trim().trim_end_matches(" kB").parse::<u64>().ok())?;
    Some(match available_kb < GB_IN_KB {
        true => Pressure::Critical,
        false => Pressure::Normal,
    })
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
            Some(Pressure::Critical)
        );
        assert_eq!(
            pressure_from_meminfo(&meminfo(1024 * 1024)),
            Some(Pressure::Normal)
        );
        assert_eq!(pressure_from_meminfo(""), None);
    }

    #[test]
    fn this_machine_says_both() {
        assert!(pressure().is_some() && load().is_some());
    }

    #[test]
    fn real_load_is_a_number() {
        let (_, load) = SystemHealth::default().read();
        assert!(load.is_finite() && load >= 0.0, "{load}");
    }
}
