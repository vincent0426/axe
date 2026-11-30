//! Daemon-wide limits: defaults for requests that set none, and ceilings no
//! request may exceed. Every protocol applies them the same way.

use std::time::Duration;

use axe::{Error, Limits};

#[derive(Debug, Clone, Default)]
pub struct Policy {
    /// `--default-timeout`, `--default-memory`, `--default-max-tasks`.
    pub defaults: Limits,
    /// `--max-timeout`.
    pub max_timeout: Option<Duration>,
    /// `--max-memory`.
    pub max_memory: Option<u64>,
}

impl Policy {
    /// Refuses defaults above their ceilings.
    pub fn validated(self) -> Result<Self, String> {
        if let (Some(d), Some(max)) = (self.defaults.timeout, self.max_timeout)
            && d > max
        {
            return Err(format!("--default-timeout {} exceeds --max-timeout {}", show(d), show(max)));
        }
        if let (Some(d), Some(max)) = (self.defaults.memory_bytes, self.max_memory)
            && d > max
        {
            return Err(format!("--default-memory {d} exceeds --max-memory {max}"));
        }
        Ok(self)
    }

    /// The limits a process gets for `requested`. A request above a ceiling
    /// fails with `LimitExceeded`, naming the flag; a limit the request
    /// leaves unset takes the default, or else the ceiling, so a ceiling
    /// also bounds requests that name no limit.
    pub fn apply(&self, requested: Limits) -> Result<Limits, Error> {
        if let (Some(t), Some(max)) = (requested.timeout, self.max_timeout)
            && t > max
        {
            return Err(Error::LimitExceeded(format!("timeout {} exceeds --max-timeout {}", show(t), show(max))));
        }
        if let (Some(m), Some(max)) = (requested.memory_bytes, self.max_memory)
            && m > max
        {
            return Err(Error::LimitExceeded(format!("memory limit {m} bytes exceeds --max-memory {max}")));
        }
        Ok(Limits {
            timeout: requested.timeout.or(self.defaults.timeout).or(self.max_timeout),
            memory_bytes: requested.memory_bytes.or(self.defaults.memory_bytes).or(self.max_memory),
            max_tasks: requested.max_tasks.or(self.defaults.max_tasks),
            ..requested
        })
    }

    /// The ceilings, as limits.
    pub fn max_limits(&self) -> Limits {
        Limits { timeout: self.max_timeout, memory_bytes: self.max_memory, ..Limits::default() }
    }
}

fn show(d: Duration) -> String {
    humantime::format_duration(d).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Policy {
        Policy {
            defaults: Limits { timeout: Some(Duration::from_secs(60)), max_tasks: Some(64), ..Limits::default() },
            max_timeout: Some(Duration::from_secs(600)),
            max_memory: Some(1 << 30),
        }
    }

    #[test]
    fn unset_limits_take_the_default_then_the_ceiling() {
        let l = policy().apply(Limits::default()).unwrap();
        assert_eq!(l.timeout, Some(Duration::from_secs(60)));
        assert_eq!(l.memory_bytes, Some(1 << 30), "no default memory: the ceiling applies");
        assert_eq!(l.max_tasks, Some(64));
        let asked = Limits { timeout: Some(Duration::from_secs(5)), max_tasks: Some(8), ..Limits::default() };
        let l = policy().apply(asked).unwrap();
        assert_eq!((l.timeout, l.max_tasks), (Some(Duration::from_secs(5)), Some(8)), "a request's own limits win");
    }

    #[test]
    fn requests_above_a_ceiling_fail_naming_the_flag() {
        let long = Limits { timeout: Some(Duration::from_secs(601)), ..Limits::default() };
        let err = policy().apply(long).unwrap_err();
        assert!(matches!(&err, Error::LimitExceeded(m) if m.contains("--max-timeout")), "{err}");
        let big = Limits { memory_bytes: Some((1 << 30) + 1), ..Limits::default() };
        let err = policy().apply(big).unwrap_err();
        assert!(matches!(&err, Error::LimitExceeded(m) if m.contains("--max-memory")), "{err}");
    }

    #[test]
    fn no_policy_changes_nothing() {
        let asked = Limits { open_files: Some(10), ..Limits::default() };
        assert_eq!(Policy::default().apply(asked.clone()).unwrap(), asked);
    }

    #[test]
    fn defaults_above_their_ceilings_are_refused() {
        let p = Policy { max_timeout: Some(Duration::from_secs(30)), ..policy() };
        assert!(p.validated().unwrap_err().contains("--default-timeout"));
    }
}
