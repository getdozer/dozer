use crate::errors::JoinError;

pub mod factory;

pub(crate) mod operator;
mod processor;
pub(crate) mod semi;

type JoinResult<T> = Result<T, JoinError>;
