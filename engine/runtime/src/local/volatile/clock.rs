use super::*;

pub struct VolatileClock {
    now: Mutex<Option<DateTime<Utc>>>,
}

impl Default for VolatileClock {
    fn default() -> Self {
        Self::at(
            Utc.timestamp_opt(1_700_000_000, 0)
                .single()
                .expect("fixed clock"),
        )
    }
}

impl VolatileClock {
    pub fn at(now: DateTime<Utc>) -> Self {
        Self {
            now: Mutex::new(Some(now)),
        }
    }

    pub fn set(&self, now: DateTime<Utc>) {
        *self.now.lock().unwrap_or_else(PoisonError::into_inner) = Some(now);
    }

    pub fn advance_to(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        let mut current = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        if current.is_none_or(|current| now > current) {
            *current = Some(now);
        }
        current.unwrap_or_else(Utc::now)
    }

    pub fn advance_by(&self, duration: ChronoDuration) -> Option<DateTime<Utc>> {
        let mut current = self.now.lock().unwrap_or_else(PoisonError::into_inner);
        let next = current.as_ref()?.checked_add_signed(duration)?;
        *current = Some(next);
        Some(next)
    }
}

impl Clock for VolatileClock {
    fn now(&self) -> DateTime<Utc> {
        self.now
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .unwrap_or_else(Utc::now)
    }
}
