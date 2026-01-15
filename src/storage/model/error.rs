#[derive(Debug)]
pub enum EngineError {
    WrongType,
    StreamIdLessOrEqual,
    StreamIdZero,
    IncrNotIntegerOrOutOfRange,
    Internal,
}

pub type EngineResult<T> = Result<T, EngineError>;
