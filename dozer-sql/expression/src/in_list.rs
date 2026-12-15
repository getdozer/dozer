use dozer_types::types::Record;
use dozer_types::types::{Field, Schema};

use crate::error::Error;
use crate::execution::Expression;

pub(crate) fn evaluate_in_list(
    schema: &Schema,
    expr: &mut Expression,
    list: &mut [Expression],
    negated: bool,
    record: &Record,
) -> Result<Field, Error> {
    let field = expr.evaluate(record, schema)?;
    if list.is_empty() {
        return Ok(Field::Boolean(negated));
    }
    if field == Field::Null {
        return Ok(Field::Null);
    }

    let mut has_null = false;
    for item in list {
        let item = item.evaluate(record, schema)?;
        if item == Field::Null {
            has_null = true;
        } else if field == item {
            return Ok(Field::Boolean(!negated));
        }
    }

    if has_null {
        Ok(Field::Null)
    } else {
        Ok(Field::Boolean(negated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_in_list_and_three_valued_null_semantics() {
        let schema = Schema::default();
        let record = Record::default();

        let mut lhs = Expression::Literal(Field::Int(2));
        let mut list = vec![
            Expression::Literal(Field::Int(1)),
            Expression::Literal(Field::Int(2)),
        ];
        assert_eq!(
            evaluate_in_list(&schema, &mut lhs, &mut list, false, &record).unwrap(),
            Field::Boolean(true)
        );
        assert_eq!(
            evaluate_in_list(&schema, &mut lhs, &mut list, true, &record).unwrap(),
            Field::Boolean(false)
        );

        let mut list_with_null = vec![
            Expression::Literal(Field::Int(1)),
            Expression::Literal(Field::Null),
        ];
        let mut missing = Expression::Literal(Field::Int(3));
        assert_eq!(
            evaluate_in_list(&schema, &mut missing, &mut list_with_null, false, &record).unwrap(),
            Field::Null
        );
        assert_eq!(
            evaluate_in_list(&schema, &mut missing, &mut list_with_null, true, &record).unwrap(),
            Field::Null
        );

        let mut null_lhs = Expression::Literal(Field::Null);
        assert_eq!(
            evaluate_in_list(&schema, &mut null_lhs, &mut list, false, &record).unwrap(),
            Field::Null
        );

        let mut empty_list: Vec<Expression> = vec![];
        assert_eq!(
            evaluate_in_list(&schema, &mut null_lhs, &mut empty_list, false, &record).unwrap(),
            Field::Boolean(false)
        );
        assert_eq!(
            evaluate_in_list(&schema, &mut null_lhs, &mut empty_list, true, &record).unwrap(),
            Field::Boolean(true)
        );
    }
}
