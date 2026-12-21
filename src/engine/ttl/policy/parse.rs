use super::{MAX_DEPTH, MAX_NODES, call, expr, literal_int, ty};
use crate::{Error, Result, schema::Record, views::Expr};
#[derive(Debug, PartialEq)]
enum Token {
    Name(String),
    Text(String),
    Number(i128),
    Open,
    Close,
    Comma,
    Plus,
    Minus,
    Op(String),
}
pub(super) fn parse(schema: &Record, text: &str, clock: bool) -> Result<Expr> {
    if text.len() > 65_536 {
        return Err(Error::ContractMismatch);
    }
    let mut tokens = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let token = match c {
            '(' => Token::Open,
            ')' => Token::Close,
            ',' => Token::Comma,
            '+' => Token::Plus,
            '-' => Token::Minus,
            '\'' => {
                let mut s = String::new();
                loop {
                    match chars.next() {
                        Some('\'') => {
                            if chars.peek() == Some(&'\'') {
                                chars.next();
                                s.push('\'');
                            } else {
                                break;
                            }
                        }
                        Some(c) => s.push(c),
                        None => return Err(Error::ContractMismatch),
                    }
                }
                Token::Text(s)
            }
            '=' | '!' | '<' | '>' => {
                let mut s = c.to_string();
                if chars.peek() == Some(&'=') {
                    s.push(chars.next().ok_or(Error::ContractMismatch)?);
                }
                if s == "!" {
                    return Err(Error::ContractMismatch);
                }
                Token::Op(s)
            }
            c if c.is_ascii_digit() => {
                let mut s = c.to_string();
                while chars.peek().is_some_and(char::is_ascii_digit) {
                    s.push(chars.next().ok_or(Error::ContractMismatch)?);
                }
                Token::Number(s.parse().map_err(|_| Error::ContractMismatch)?)
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let mut s = c.to_string();
                while chars
                    .peek()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == '_')
                {
                    s.push(chars.next().ok_or(Error::ContractMismatch)?);
                }
                Token::Name(s)
            }
            _ => return Err(Error::ContractMismatch),
        };
        tokens.push(token);
        if tokens.len() > MAX_NODES {
            return Err(Error::ContractMismatch);
        }
    }
    let mut p = Parser {
        schema,
        tokens,
        index: 0,
    };
    let e = p.expression(0, 0)?;
    if p.index != p.tokens.len() {
        return Err(Error::ContractMismatch);
    }
    let mut nodes = 0;
    expr::check(schema, &e, clock, 0, &mut nodes)?;
    Ok(e)
}
struct Parser<'a> {
    schema: &'a Record,
    tokens: Vec<Token>,
    index: usize,
}
impl Parser<'_> {
    fn word(&mut self, w: &str) -> bool {
        if matches!(self.tokens.get(self.index),Some(Token::Name(n)) if n.eq_ignore_ascii_case(w)) {
            self.index += 1;
            true
        } else {
            false
        }
    }
    fn token(&mut self, t: &Token) -> bool {
        if self.tokens.get(self.index) == Some(t) {
            self.index += 1;
            true
        } else {
            false
        }
    }
    fn expression(&mut self, min: u8, depth: usize) -> Result<Expr> {
        if depth >= MAX_DEPTH {
            return Err(Error::ContractMismatch);
        }
        let mut left = if self.word("NOT") {
            let arg = self.expression(3, depth + 1)?;
            call("not", vec![arg], ty("bool"))
        } else if self.token(&Token::Open) {
            let e = self.expression(0, depth + 1)?;
            if !self.token(&Token::Close) {
                return Err(Error::ContractMismatch);
            }
            e
        } else {
            self.atom(depth + 1)?
        };
        let mut operations = 0;
        loop {
            let (precedence, op) = match self.tokens.get(self.index) {
                Some(Token::Name(n)) if n.eq_ignore_ascii_case("OR") => (1, "or"),
                Some(Token::Name(n)) if n.eq_ignore_ascii_case("AND") => (2, "and"),
                Some(Token::Name(n)) if n.eq_ignore_ascii_case("IS") => (4, "is"),
                Some(Token::Op(s)) => (
                    4,
                    match s.as_str() {
                        "=" => "eq",
                        "!=" => "ne",
                        "<" => "lt",
                        "<=" => "le",
                        ">" => "gt",
                        ">=" => "ge",
                        _ => return Err(Error::Unsupported),
                    },
                ),
                Some(Token::Plus) => (5, "interval"),
                _ => break,
            };
            if precedence < min {
                break;
            }
            operations += 1;
            if depth + operations >= MAX_DEPTH {
                return Err(Error::ContractMismatch);
            }
            self.index += 1;
            left = if op == "is" {
                let not = self.word("NOT");
                if !self.word("NULL") {
                    return Err(Error::ContractMismatch);
                }
                call(
                    if not { "is_not_null" } else { "is_null" },
                    vec![left],
                    ty("bool"),
                )
            } else if op == "interval" {
                if !self.word("INTERVAL") {
                    return Err(Error::Unsupported);
                }
                let negative = self.token(&Token::Minus);
                if !negative {
                    self.token(&Token::Plus);
                }
                let Some(Token::Number(n)) = self.tokens.get(self.index) else {
                    return Err(Error::ContractMismatch);
                };
                let n = if negative {
                    n.checked_neg().ok_or(Error::ContractMismatch)?
                } else {
                    *n
                };
                self.index += 1;
                let Some(Token::Name(unit)) = self.tokens.get(self.index) else {
                    return Err(Error::ContractMismatch);
                };
                expr::unit(unit)?;
                let function = format!("ttl_add_{}", unit.to_ascii_lowercase());
                self.index += 1;
                call(
                    &function,
                    vec![
                        left,
                        literal_int(i64::try_from(n).map_err(|_| Error::ContractMismatch)?),
                    ],
                    ty("timestamp"),
                )
            } else {
                let right = self.expression(precedence + 1, depth + 1)?;
                call(op, vec![left, right], ty("bool"))
            };
        }
        Ok(left)
    }
    fn atom(&mut self, depth: usize) -> Result<Expr> {
        let negative = self.token(&Token::Minus);
        let token = self.tokens.get(self.index).ok_or(Error::ContractMismatch)?;
        self.index += 1;
        match token {
            Token::Number(n) => Ok(literal_int(
                i64::try_from(if negative {
                    n.checked_neg().ok_or(Error::ContractMismatch)?
                } else {
                    *n
                })
                .map_err(|_| Error::ContractMismatch)?,
            )),
            Token::Text(s) if !negative => Ok(Expr::Literal {
                data_type: ty("utf8"),
                value: s.as_bytes().to_vec(),
            }),
            Token::Name(n) if !negative => {
                let n = n.clone();
                if n.eq_ignore_ascii_case("true") || n.eq_ignore_ascii_case("false") {
                    return Ok(Expr::Literal {
                        data_type: ty("bool"),
                        value: vec![u8::from(n.eq_ignore_ascii_case("true"))],
                    });
                }
                if n.eq_ignore_ascii_case("null") {
                    return Ok(Expr::Literal {
                        data_type: ty("null"),
                        value: vec![],
                    });
                }
                if self.token(&Token::Open) {
                    let mut args = Vec::new();
                    if !self.token(&Token::Close) {
                        loop {
                            args.push(self.expression(0, depth + 1)?);
                            if self.token(&Token::Close) {
                                break;
                            }
                            if !self.token(&Token::Comma) {
                                return Err(Error::ContractMismatch);
                            }
                        }
                    }
                    let function = n.to_ascii_lowercase();
                    match function.as_str() {
                        "now64" => {
                            if args.len() != 1
                                || !matches!(&args[0],Expr::Literal{data_type,value} if *data_type==ty("i64") && value.as_slice()==9_i64.to_le_bytes())
                            {
                                return Err(Error::Unsupported);
                            }
                            Ok(call("ttl_cutoff", vec![], ty("timestamp")))
                        }
                        "greatest" | "addyears" => Ok(call(&function, args, ty("timestamp"))),
                        _ => Err(Error::Unsupported),
                    }
                } else {
                    let field = self
                        .schema
                        .fields
                        .iter()
                        .find(|f| f.name == n)
                        .ok_or(Error::ContractMismatch)?;
                    Ok(Expr::Field {
                        id: field.id,
                        data_type: field.data_type.clone(),
                    })
                }
            }
            _ => Err(Error::ContractMismatch),
        }
    }
}
