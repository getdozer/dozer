use dozer_types::types::Record;
use dozer_types::types::{Field, Schema};

use crate::comparison::evaluate_eq;
use crate::error::Error;
use crate::execution::Expression;

pub(crate) fn evaluate_in_list(
    schema: &Schema,
    expr: &mut Expression,
    list: &mut [Expression],
    negated: bool,
    record: &Record,
) -> Result<Field, Error> {
    let mut value = Expression::Literal(expr.evaluate(record, schema)?);
    let mut result = Field::Boolean(negated);
    for item in list {
        match evaluate_eq(schema, &mut value, item, record)? {
            Field::Boolean(true) => return Ok(Field::Boolean(!negated)),
            Field::Null => result = Field::Null,
            _ => {}
        }
    }
    Ok(result)
}
