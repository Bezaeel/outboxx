use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ResultStatus {
    Success,
    Invalid,
    NotFound,
    Error,
}

#[derive(Debug, Serialize)]
pub struct ValidationError {
    // pub identifier: String,
    pub errors: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct BezResult<T>
where
    T: Serialize,
{
    pub status: ResultStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<T>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

impl<T: Serialize> BezResult<T> {
    pub fn success(value: Option<T>) -> Self {
        Self {
            status: ResultStatus::Success,
            message: None,
            value,
            errors: vec![],
        }
    }

    pub fn success_with_message(value: Option<T>, message: Option<String>) -> Self {
        Self {
            status: ResultStatus::Success,
            message,
            value,
            errors: vec![],
        }
    }

    pub fn invalid(validation_error: Option<ValidationError>) -> Self {
        Self {
            status: ResultStatus::Invalid,
            message: None,
            value: None,
            errors: validation_error.map(|ve| ve.errors).unwrap_or_default(),
        }
    }

    pub fn invalid_with_message(message: String, validation_error: Option<ValidationError>) -> Self {
        Self {
            status: ResultStatus::Invalid,
            message: Some(message),
            value: None,
            errors: validation_error.map(|ve| ve.errors).unwrap_or_default(),
        }
    }

    pub fn not_found(message: Option<String>) -> Self {
        Self {
            status: ResultStatus::NotFound,
            message,
            value: None,
            errors: vec![],
        }
    }

    pub fn error(errors: Option<Vec<String>>) -> Self {
        Self {
            status: ResultStatus::Error,
            message: None,
            value: None,
            errors: errors.unwrap(),
        }
    }

    pub fn error_with_message(errors: Option<Vec<String>>, message: Option<String>) -> Self {
        Self {
            status: ResultStatus::Error,
            message,
            value: None,
            errors: errors.unwrap(),
        }
    }

    pub fn is_success(&self) -> bool {
        self.status == ResultStatus::Success
    }

    pub fn is_validation_error(&self) -> bool {
        self.status == ResultStatus::Invalid && !self.errors.is_empty()
    }

    pub fn is_error(&self) -> bool {
        self.status == ResultStatus::Error && !self.errors.is_empty()
    }

    pub fn is_not_found(&self) -> bool {
        self.status == ResultStatus::NotFound
    }

    
    /// Map the value of a successful result to a different type
    /// Preserves the message, status, and errors
    pub fn map<U, F>(self, f: F) -> BezResult<U>
    where
        U: Serialize,
        F: FnOnce(T) -> U,
    {
        BezResult {
            status: self.status,
            message: self.message,
            value: self.value.map(f),
            errors: self.errors,
        }
    }
}
