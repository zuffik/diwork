//! Problems that are looked into again and again, but said only once.

/// One thing that may fail. Each failure is said once, until it works again or
/// fails in another way.
#[derive(Default)]
pub struct Trouble {
    said: Option<String>,
}

impl Trouble {
    pub fn say(&mut self, problem: String) {
        if self.is_news(&problem) {
            eprintln!("diwork: {problem}");
        }
    }

    /// Whether there was any trouble until now.
    pub fn over(&mut self) -> bool {
        self.said.take().is_some()
    }

    /// Says the problem when there is no value.
    pub fn unless<T>(&mut self, value: Option<T>, problem: impl FnOnce() -> String) -> Option<T> {
        match value {
            Some(_) => {
                self.over();
            }
            None => self.say(problem()),
        }
        value
    }

    fn is_news(&mut self, problem: &str) -> bool {
        let news = self.said.as_deref() != Some(problem);
        self.said = Some(problem.into());
        news
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_problem_is_news_once_until_it_is_over() {
        let mut trouble = Trouble::default();
        assert!(!trouble.over());
        assert!(trouble.is_news("full"));
        assert!(!trouble.is_news("full"));
        assert!(trouble.is_news("gone"));
        assert!(trouble.over());
        assert!(trouble.is_news("gone"));
    }
}
