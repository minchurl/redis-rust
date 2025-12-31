#[derive(Debug)]
pub enum ParseError {
    Utf8ParsingError,
    IntParsingError,
    InvalidType,
    InvalidBulkStringLength,
    InvalidArrayLength,
}
impl From<std::string::FromUtf8Error> for ParseError {
    fn from(_: std::string::FromUtf8Error) -> Self {
        ParseError::Utf8ParsingError
    }
}
impl From<std::num::ParseIntError> for ParseError {
    fn from(_: std::num::ParseIntError) -> Self {
        ParseError::IntParsingError
    }
}

impl ParseError {
    pub fn to_string(&self) -> &'static str {
        match self {
            ParseError::Utf8ParsingError => "Parse Error: Utf8ParsingError",
            ParseError::IntParsingError => "Parse Error: IntParsingError",
            ParseError::InvalidType => "Parse Error: InvalidType",
            ParseError::InvalidBulkStringLength => "Parse Error: InvalidBulkStringLength",
            ParseError::InvalidArrayLength => "Parse Error: InvalidArrayLength",
        }
    }
}
