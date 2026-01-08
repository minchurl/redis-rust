#[derive(Debug)]
pub enum EngineError {
    WrongType,
    StreamIdLessOrEqual,
    StreamIdZero,
    Internal,
}

pub type EngineResult<T> = Result<T, EngineError>;
