/// Execute a pre-bound relationship.
///
/// # Errors
/// Returns an error if the catalog binding has changed or execution fails.
pub fn execute(
    catalog: &::mpblaze_base::catalog::Catalog<'_>,
    limits: ::mpblaze_base::relations::Limits<'_>,
    emit: impl FnMut(
        Option<&::mpblaze_base::catalog::Record>,
        Option<&::mpblaze_base::catalog::Record>,
    ) -> ::mpblaze_base::Result<()>,
) -> ::mpblaze_base::Result<::mpblaze_base::relations::JoinStats> {
    use ::mpblaze_base::relations::{Cardinality, JoinAlgorithm, JoinKind, spec::Link};

    let link = Link {
        left: "trades".to_owned(),
        right: "docs".to_owned(),
        kind: JoinKind::Inner,
        cardinality: Cardinality::ManyToOne,
        algorithm: JoinAlgorithm::Auto,
    };
    if catalog.binding(&link)?
        != [
            185, 87, 124, 40, 31, 222, 61, 6, 156, 88, 246, 167, 185, 125, 142, 12, 248, 188, 61,
            154, 210, 203, 109, 31, 161, 15, 160, 25, 211, 31, 86, 163,
        ]
    {
        return Err(::mpblaze_base::Error::ContractMismatch);
    }
    catalog.execute(&link, limits, emit)
}
