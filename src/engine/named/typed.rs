//! The caller-visible contract of a sealed catalog plan.
use super::{binding, parser};
use crate::{
    Error, Result,
    engine::data::Kind,
    schema::{DataType, Field, Record},
    views::{Expr, Plan},
};
use std::{collections::HashSet, fmt::Write};

#[cfg(test)]
#[path = "typed.tests.rs"]
mod tests;

fn field<'a>(schema: &'a Record, expr: &Expr) -> Result<&'a Field> {
    let Expr::Field { id, data_type } = expr else {
        return Err(Error::ContractMismatch);
    };
    schema
        .fields
        .iter()
        .find(|f| f.id == *id && &f.data_type == data_type)
        .ok_or(Error::ContractMismatch)
}

fn nullable_call(function: &str) -> bool {
    !matches!(function, "count" | "time_bucket")
}

struct Signature(blake3::Hasher);

impl Signature {
    fn count(&mut self, n: usize) {
        self.0.update(&(n as u64).to_le_bytes());
    }

    fn text(&mut self, text: &str) {
        self.count(text.len());
        self.0.update(text.as_bytes());
    }

    fn ty(&mut self, ty: &DataType) {
        self.text(&ty.name);
        self.count(ty.parameters.len());
        for component in &ty.parameters {
            self.text(component);
        }
    }

    fn field(&mut self, field: &Field) {
        self.0.update(b"F").update(&field.id.to_le_bytes());
        self.text(&field.name);
        self.ty(&field.data_type);
        self.0.update(&[u8::from(field.nullable)]);
    }

    fn outputs(&mut self, schema: &Record, expressions: &[Expr]) -> Result<()> {
        self.count(expressions.len());
        for expr in expressions {
            if let Expr::Call {
                function,
                args,
                data_type,
            } = expr
            {
                self.0.update(b"C");
                self.text(function);
                self.ty(data_type);
                self.0.update(&[u8::from(nullable_call(function))]);
                self.count(args.len());
                for arg in args {
                    if let Expr::Parameter(name) = arg {
                        self.0.update(b"P");
                        self.text(name);
                    } else {
                        self.field(field(schema, arg)?);
                    }
                }
            } else {
                self.field(field(schema, expr)?);
            }
        }
        Ok(())
    }
}

// Filters, ordering and registry versions affect execution but do not
// change the input or output layout of a dynamic or hybrid invocation.
pub(super) fn signature(schema: &Record, plan: &Plan) -> Result<Vec<u8>> {
    let mut hash = Signature(blake3::Hasher::new());
    hash.0.update(b"MPBlazeBase/view-signature/v1");
    hash.text(&plan.definition.name);
    hash.0.update(&[u8::from(plan.definition.aggregate)]);
    hash.count(plan.parameters.len());
    for parameter in &plan.parameters {
        hash.text(&parameter.name);
        hash.ty(&parameter.data_type);
    }
    hash.outputs(schema, &plan.group_by)?;
    hash.outputs(schema, &plan.definition.expressions)?;
    Ok(hash.0.finalize().as_bytes().to_vec())
}

fn identifier<'a>(names: &mut HashSet<&'a str>, name: &'a str) -> Result<()> {
    parser::identifier(name)?;
    if !names.insert(name) {
        return Err(Error::InvalidSchema);
    }
    Ok(())
}

fn parameters(plan: &Plan, source: &mut String) -> Result<()> {
    source.push_str("#[derive(Debug, Clone, PartialEq)]\npub struct Parameters {\n");
    let mut names = HashSet::new();
    let mut values = String::new();
    for parameter in &plan.parameters {
        let name = &parameter.name;
        identifier(&mut names, name)?;
        let ty = &parameter.data_type;
        let (rust, encoder) = match ty.name.as_str() {
            "i64" => ("i64", "signed"),
            "u64" => ("u64", "unsigned"),
            "duration_ns" => ("u64", "duration_ns"),
            "decimal" => ("i128", "decimal"),
            _ => return Err(Error::ContractMismatch),
        };
        binding::validate_parameter(ty)?;
        let _ = writeln!(source, "    pub p_{name}: {rust},");
        let _ = write!(
            values,
            "            ::mpblaze_base::engine::ViewValue::{encoder}(self.p_{name}"
        );
        if let [_, scale] = ty.parameters.as_slice() {
            let _ = write!(values, ", {}", binding::component(scale)?);
        }
        values.push_str("),\n");
    }
    source.push_str("}\nimpl Parameters {\n");
    if plan.parameters.is_empty() {
        source.push_str("    #[allow(clippy::unused_self)]\n");
    }
    source.push_str("    fn encode(&self) -> ::std::vec::Vec<::mpblaze_base::Value> {\n");
    source.push_str("        ::std::vec![\n");
    source.push_str(&values);
    source.push_str("        ]\n    }\n}\n");
    Ok(())
}

fn physical(kind: Kind) -> (&'static str, &'static str) {
    match kind {
        Kind::Bool => ("Bool", "bool"),
        Kind::I8 => ("I8", "i8"),
        Kind::I16 => ("I16", "i16"),
        Kind::I32 => ("I32", "i32"),
        Kind::I64 => ("I64", "i64"),
        Kind::I128 => ("I128", "i128"),
        Kind::U8 => ("U8", "u8"),
        Kind::U16 => ("U16", "u16"),
        Kind::U32 => ("U32", "u32"),
        Kind::U64 => ("U64", "u64"),
        Kind::U128 => ("U128", "u128"),
        Kind::F32 => ("F32", "f32"),
        Kind::F64 => ("F64", "f64"),
        Kind::Binary => ("Binary", "::std::vec::Vec<u8>"),
        Kind::Utf8 => ("Utf8", "::std::string::String"),
    }
}

struct Output {
    fields: String,
    reads: String,
    names: String,
}

const CELL: &str = "::mpblaze_base::engine::Cell";
const SOME: &str = "::std::option::Option::Some";
const NONE: &str = "::std::option::Option::None";
const REJECT: &str = "return ::std::result::Result::Err(::mpblaze_base::Error::ContractMismatch)";

impl Output {
    fn column(&mut self, name: &str, kind: Kind, nullable: bool) {
        let (variant, rust) = physical(kind);
        if nullable {
            let pattern = format!("{SOME}({CELL}::{variant}(value))");
            let _ = writeln!(
                self.fields,
                "    pub c_{name}: ::std::option::Option<{rust}>,"
            );
            let _ = writeln!(
                self.reads,
                "        let c_{name} = match cells.next() {{\n            {pattern} => {SOME}(value),\n            {SOME}({CELL}::Null) => {NONE},\n            _ => {REJECT},\n        }};"
            );
        } else {
            let _ = writeln!(self.fields, "    pub c_{name}: {rust},");
            let _ = writeln!(
                self.reads,
                "        let {SOME}({CELL}::{variant}(c_{name})) = cells.next() else {{ {REJECT} }};"
            );
        }
        let _ = writeln!(self.names, "            c_{name},");
    }

    fn emit(&self, source: &mut String) {
        source.push_str("#[derive(Debug, Clone, PartialEq)]\npub struct Output {\n");
        source.push_str(&self.fields);
        source.push_str("}\nimpl Output {\n");
        source.push_str(
            "    fn decode(row: ::mpblaze_base::engine::Row) -> ::mpblaze_base::Result<Self> {\n",
        );
        source.push_str("        let mut cells = row.into_iter();\n");
        source.push_str(&self.reads);
        let _ = writeln!(source, "        if cells.next().is_some() {{ {REJECT} }}");
        source.push_str("        ::std::result::Result::Ok(Self {\n");
        source.push_str(&self.names);
        source.push_str("        })\n    }\n}\n");
    }
}

// Only catalog plans are emitted. Never interpolate a logical type or a
// function from the document as Rust tokens.
pub(super) fn source(schema: &Record, plan: &Plan) -> Result<String> {
    let mut source = String::new();
    parameters(plan, &mut source)?;
    let mut output = Output {
        fields: String::new(),
        reads: String::new(),
        names: String::new(),
    };
    let mut names = HashSet::new();
    for (i, expr) in plan.group_by.iter().enumerate() {
        let kind = match expr {
            Expr::Call { function, .. } if function == "time_bucket" => Kind::I64,
            _ => Kind::parse(field(schema, expr)?)?,
        };
        output.column(&format!("group_{i}"), kind, false);
    }
    for (i, expr) in plan.definition.expressions.iter().enumerate() {
        if plan.definition.aggregate {
            let Expr::Call {
                function,
                data_type,
                ..
            } = expr
            else {
                return Err(Error::ContractMismatch);
            };
            let kind = match data_type.name.as_str() {
                "u64" => Kind::U64,
                "i128" | "decimal" => Kind::I128,
                _ => return Err(Error::ContractMismatch),
            };
            output.column(&format!("value_{i}"), kind, nullable_call(function));
        } else {
            let field = field(schema, expr)?;
            identifier(&mut names, &field.name)?;
            output.column(&field.name, Kind::parse(field)?, field.nullable);
        }
    }
    output.emit(&mut source);
    Ok(source)
}
