// Copyright (c) 2026 Columnar Technologies Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// SQL syntax information identifiers from the Arrow Flight SQL protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum SqlInfoSyntax {
    DdlCatalog = 500,
    DdlSchema = 501,
    DdlTable = 502,
    IdentifierCase = 503,
    IdentifierQuoteChar = 504,
    QuotedIdentifierCase = 505,
    AllTablesAreSelectable = 506,
    NullOrdering = 507,
    Keywords = 508,
    NumericFunctions = 509,
    StringFunctions = 510,
    SystemFunctions = 511,
    DatetimeFunctions = 512,
    SearchStringEscape = 513,
    ExtraNameCharacters = 514,
    SupportsColumnAliasing = 515,
    NullPlusNullIsNull = 516,
    SupportsConvert = 517,
    SupportsTableCorrelationNames = 518,
    SupportsDifferentTableCorrelationNames = 519,
    SupportsExpressionsInOrderBy = 520,
    SupportsOrderByUnrelated = 521,
    SupportedGroupBy = 522,
    SupportsLikeEscapeClause = 523,
    SupportsNonNullableColumns = 524,
    SupportedGrammar = 525,
    Ansi92SupportedLevel = 526,
    SupportsIntegrityEnhancementFacility = 527,
    OuterJoinsSupportLevel = 528,
    SchemaTerm = 529,
    ProcedureTerm = 530,
    CatalogTerm = 531,
    CatalogAtStart = 532,
    SchemasSupportedActions = 533,
    CatalogsSupportedActions = 534,
    SupportedPositionedCommands = 535,
    SelectForUpdateSupported = 536,
    StoredProceduresSupported = 537,
    SupportedSubqueries = 538,
    CorrelatedSubqueriesSupported = 539,
    SupportedUnions = 540,
    MaxBinaryLiteralLength = 541,
    MaxCharLiteralLength = 542,
    MaxColumnNameLength = 543,
    MaxColumnsInGroupBy = 544,
    MaxColumnsInIndex = 545,
    MaxColumnsInOrderBy = 546,
    MaxColumnsInSelect = 547,
    MaxColumnsInTable = 548,
    MaxConnections = 549,
    MaxCursorNameLength = 550,
    MaxIndexLength = 551,
    DbSchemaNameLength = 552,
    MaxProcedureNameLength = 553,
    MaxCatalogNameLength = 554,
    MaxRowSize = 555,
    MaxRowSizeIncludesBlobs = 556,
    MaxStatementLength = 557,
    MaxStatements = 558,
    MaxTableNameLength = 559,
    MaxTablesInSelect = 560,
    MaxUsernameLength = 561,
    DefaultTransactionIsolation = 562,
    TransactionsSupported = 563,
    SupportedTransactionsIsolationLevels = 564,
    DataDefinitionCausesTransactionCommit = 565,
    DataDefinitionsInTransactionsIgnored = 566,
    SupportedResultSetTypes = 567,
    SupportedConcurrenciesForResultSetUnspecified = 568,
    SupportedConcurrenciesForResultSetForwardOnly = 569,
    SupportedConcurrenciesForResultSetScrollSensitive = 570,
    SupportedConcurrenciesForResultSetScrollInsensitive = 571,
    BatchUpdatesSupported = 572,
    SavepointsSupported = 573,
    NamedParametersSupported = 574,
    LocatorsUpdateCopy = 575,
    StoredFunctionsUsingCallSyntaxSupported = 576,
    SubstraitDialect = 577,
    SubstraitDialectHash = 578,
}

impl From<SqlInfoSyntax> for u32 {
    fn from(value: SqlInfoSyntax) -> Self {
        value as u32
    }
}
