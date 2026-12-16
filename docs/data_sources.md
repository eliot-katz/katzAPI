# IndustriaScope — Data Sources

## 1. Purpose

This document describes the external data sources integrated or considered by IndustriaScope.

It records source characteristics, access mechanisms, data contracts, exploratory findings, operational constraints, data quality considerations, and planned analytical applications.

## 2. Source Selection Principles

External sources are evaluated according to:

- Relevance to industrial and geopolitical intelligence.
- Data accessibility.
- Historical coverage.
- Update frequency.
- Data quality.
- Schema stability.
- Licensing and redistribution conditions.
- Provenance.
- Operational reliability.
- Collection and processing costs.

Source availability does not automatically imply permission to redistribute all retrieved content.

## 3. Source Inventory

| Source | Domain | Status |
|---|---|---|
| GDELT 2.0 | Geopolitical events and media observations | Integrated |
| Eurostat | European economic and industrial statistics | Planned |
| UN Comtrade | International trade | Planned |
| World Bank Open Data | Economic and development indicators | Planned |
| INSEE | French economic statistics | Candidate |
| RTE | Electricity and energy data | Candidate |
| EUR-Lex | European legislation | Candidate |
| French National Assembly | Parliamentary activity | Candidate |
| Géorisques and ARIA | Industrial and environmental risks | Candidate |
| ACLED | Political violence and conflict observations | Candidate, subject to licensing review |

Only GDELT currently has an implemented ingestion pipeline.

## 4. GDELT Project

### 4.1 Overview

The Global Database of Events, Language, and Tone provides automatically extracted information from global news and media sources.

IndustriaScope uses GDELT as an initial source of geopolitical and industrial observations.

GDELT records should be interpreted as machine-generated representations of media coverage.

They are not independently verified descriptions of real-world events.

Official documentation:

- https://www.gdeltproject.org/
- https://www.gdeltproject.org/data.html

### 4.2 Integrated Datasets

| Dataset | Expected columns | Archive suffix |
|---|---:|---|
| Events | 61 | `.export.CSV.zip` |
| Mentions | 16 | `.mentions.CSV.zip` |
| Global Knowledge Graph | 27 | `.gkg.csv.zip` |

The archive contents use tab-separated records.

Original archives are retained in Bronze storage.

### 4.3 Publication Frequency

GDELT 2.0 incremental datasets are normally published at approximately fifteen-minute intervals.

This corresponds theoretically to:

- 96 publication intervals per day.
- 35,040 publication intervals per non-leap year.
- Up to 105,120 archives per non-leap year across the three datasets.

These are theoretical publication counts, not measured completeness guarantees.

Actual availability may differ.

## 5. Source Access

### 5.1 Latest Manifest

```text
https://data.gdeltproject.org/gdeltv2/lastupdate.txt
```

The latest manifest advertises source archives and their integrity metadata.

Each entry contains:

- Expected archive size.
- Expected MD5 checksum.
- Archive URL.

The collector parses the manifest and groups files by publication timestamp.

### 5.2 Historical Manifest

```text
https://data.gdeltproject.org/gdeltv2/masterfilelist.txt
```

The historical manifest is intended to support discovery of older publications.

Historical manifest ingestion is not yet implemented.

The current persistent backlog can recover previously registered files, but cannot independently discover publications that were never registered.

### 5.3 Archive Naming

Example publication:

```text
20261210154500.export.CSV.zip
20261210154500.mentions.CSV.zip
20261210154500.gkg.csv.zip
```

The fourteen-digit timestamp represents the archive publication timestamp.

### 5.4 URL Validation

The collector restricts source archive URLs to the expected GDELT host and path.

HTTP URLs are normalized to HTTPS.

Unexpected URL parameters and fragments are rejected.

The collector does not introduce cache-busting query parameters.

## 6. Dataset Characteristics

### 6.1 Events

The Events dataset represents automatically coded event observations.

Relevant information includes:

- Global event identity.
- Event date.
- Actor identities.
- Actor countries.
- Event codes.
- Event classifications.
- Geographic information.
- Media coverage indicators.
- Source URL.
- Publication-related timestamps.

The logical event identifier is `GLOBALEVENTID`.

CAMEO event codes must be treated as strings where leading zeros are meaningful.

Automatically assigned actor identities, event codes, and geographic fields may contain errors.

### 6.2 Mentions

The Mentions dataset represents media mentions associated with event records.

Relevant information includes:

- Referenced global event identity.
- Mention timestamp.
- Document identifier.
- Source information.
- Confidence-related fields.
- Mention position information.

Multiple mentions may reference the same event.

A Mentions archive may reference events originating from earlier publications.

Consequently, a join restricted to a single publication interval is not expected to resolve every referenced event.

### 6.3 Global Knowledge Graph

The Global Knowledge Graph provides extracted document-level information.

Relevant information includes:

- Document identity.
- Themes.
- Locations.
- Persons.
- Organizations.
- Tone.
- Additional extracted metadata.

GKG records are particularly relevant to future sector classification, entity extraction, clustering, and evidence retrieval.

The dataset contains complex encoded fields that will require explicit parsing during Silver processing.

## 7. Dataset Relationships

```mermaid
flowchart LR
    E[Events: GLOBALEVENTID] -->|Logical one-to-many| M[Mentions: GLOBALEVENTID]
    M -.->|Potential document identifier match| G[GKG: DocumentIdentifier]
```

The Events-to-Mentions relationship is based on `GLOBALEVENTID`.

The Mentions-to-GKG relationship may be explored through document identifiers.

The latter is not assumed to be unique or exhaustive.

Historical joins must preserve unresolved references instead of silently discarding them.

## 8. Temporal Semantics

IndustriaScope distinguishes three primary temporal concepts.

### Event Date

The date associated with the underlying coded event.

### Publication Timestamp

The timestamp identifying the source archive publication.

This timestamp is used for:

- Source file identity.
- Publication grouping.
- Bronze partitioning.
- Historical discovery.
- Ingestion backlog ordering.

### Ingestion Timestamp

The time at which IndustriaScope processes or stores the archive.

These timestamps may differ substantially.

An archive published today may contain observations referring to earlier events.

All operational timestamps are normalized to UTC.

## 9. Source File Contracts

A source file contract contains:

| Field | Purpose |
|---|---|
| source | External source identity |
| dataset | Dataset identity |
| publication_timestamp | Source publication time |
| filename | Original archive filename |
| url | Source archive URL |
| expected_size | Expected compressed byte count |
| checksum | Expected MD5 checksum |

The deterministic file identity combines source, dataset, and publication timestamp.

Example:

```text
gdelt:mentions:20261210154500
```

The source file identity is independent of the selected storage target.

## 10. Initial Exploratory Data Analysis

### 10.1 Experimental Context

Initial exploration was performed on December 10, 2026.

The latest manifest advertised publication `20261210161500`.

Its Events archive returned HTTP 404.

An earlier complete publication, `20261210154500`, was selected for exploratory analysis.

All three selected archives were downloaded and passed ZIP integrity checks.

### 10.2 Archive Characteristics

| Dataset | Approximate compressed size | Approximate extracted size |
|---|---:|---:|
| Events | 88 KiB | 504 KiB |
| Mentions | 124 KiB | 776 KiB |
| GKG | 5.5 MiB | 18 MiB |

GKG represented most of the compressed and extracted data volume.

The selected publication is a single experimental sample and must not be treated as representative of all GDELT publications.

### 10.3 Structural Analysis

| Dataset | Valid records | Expected columns |
|---|---:|---:|
| Events | 1,245 | 61 |
| Mentions | 3,488 | 16 |
| GKG | 1,330 | 27 |

The exploratory scripts checked tab-separated record structure and missing values.

All reported valid records matched the expected column count.

Structural validity does not establish semantic accuracy.

### 10.4 Missing Values

The exploratory analysis identified substantial missingness in several fields.

Examples from the selected sample include:

| Dataset | Column position | Missingness |
|---|---:|---:|
| Events | 25 | 100% |
| Mentions | 15 | 100% |
| Mentions | 16 | 100% |
| GKG | 26 | 100% |
| GKG | 21 | 96.02% |
| GKG | 6 | 89.92% |
| GKG | 7 | 89.92% |
| GKG | 23 | 84.21% |
| GKG | 20 | 83.91% |

Column positions are one-based exploratory indices.

Missingness must be interpreted according to official field semantics.

A missing optional value does not necessarily indicate an invalid record.

Future Silver processing should preserve optional missing values as NULL and quarantine records with invalid required fields.

### 10.5 Event and Mention Relationships

The exploratory relationship analysis reported:

| Metric | Result |
|---|---:|
| Unique event identities | 1,245 |
| Distinct event identities referenced by Mentions | 2,325 |
| Common event identities | 1,245 |
| Referenced identities absent from the local Events archive | 1,080 |
| Local event identities without matching Mentions | 0 |
| Local distinct-identity join coverage | 53.55% |

The coverage metric is based on distinct referenced event identities, not individual Mentions rows.

All locally observed event identities had at least one matching mention in the selected sample.

However, many Mentions references could not be resolved using only the corresponding local Events archive.

This finding supports historical joins and preservation of unresolved references.

### 10.6 Exploratory Scripts

The initial exploration used:

```text
scripts/exploration/analyze_gdelt.py
scripts/exploration/analyze_gdelt_relations.py
```

These scripts supported source understanding before implementation of the persistent ingestion pipeline.

## 11. Archive Integrity

The ingestion pipeline validates:

1. Expected compressed archive size.
2. MD5 checksum.
3. ZIP structure.
4. Expected archive member name.
5. Uncompressed size limit.
6. ZIP CRC integrity.

The original archive is preserved in Bronze storage.

Default limits are:

| Parameter | Default |
|---|---:|
| Maximum compressed archive size | 100 MiB |
| Maximum uncompressed archive size | 500 MiB |
| Streaming chunk size | 1 MiB |

MD5 is used to verify compatibility with source-provided checksums, not as a cryptographic authenticity guarantee.

The source manifest itself remains an external trust dependency.

## 12. Source Availability and Partial Publications

Live ingestion experiments identified archives that returned HTTP 404 despite being listed in the latest manifest.

The behavior affected Events and GKG archives.

Other archives from the same publication remained available.

Previously unavailable archives were later downloaded successfully.

The ingestion architecture therefore treats each archive independently.

A publication may be partially available without preventing ingestion of its available datasets.

Manifest completeness and actual download availability are distinct concepts.

Referential completeness between datasets is also a separate concern.

## 13. HTTP Negative Response Caching

Further investigation identified HTTP 404 responses containing cache freshness metadata.

Observed headers included:

- Cache-Control.
- Age.
- Date.
- Expires.

Some responses advertised a freshness lifetime of 3,600 seconds.

Repeated requests returned increasing cache ages and stable expiration timestamps.

This behavior is consistent with negative HTTP response caching.

The precise origin-side cause of the initial HTTP 404 responses remains unknown.

### 13.1 Evaluated Approaches

The investigation evaluated:

- Repeated requests.
- Cache-Control request directives.
- Pragma request directives.
- Identity content encoding.
- Different HTTP clients.
- Cache-busting query parameters.
- Delayed historical retries.

Request modifications and cache-busting parameters did not reliably resolve the observed failures.

### 13.2 Adopted Strategy

IndustriaScope uses persistent cache-aware retry scheduling for eligible HTTP 404 responses.

The policy combines classical exponential backoff with the remaining estimated cache freshness.

No worker is blocked until retry eligibility.

The archive is recovered through a future ingestion run when eligible.

See:

- [ADR-006](decisions/006-cache-aware-retry-policy.md)
- [Cache-Aware Retry Technical Documentation](ingestion/cache-aware-retry.md)

## 14. Historical Recovery

Previously registered archives can remain in the persistent backlog after disappearing from the latest manifest.

Eligible historical files are merged into future work queues.

This allows recovery from temporary source unavailability.

The mechanism does not yet provide comprehensive historical coverage.

Historical manifest discovery and backfill are required to identify publications missed during periods when ingestion was not running.

## 15. Bronze Storage Organization

Original GDELT archives are stored using publication-time partitions.

```text
bronze/
└── gdelt/
    ├── events/
    ├── mentions/
    └── gkg/
```

Example object key:

```text
gdelt/gkg/year=2026/month=12/day=15/hour=22/20261215224500.gkg.csv.zip
```

Stored metadata includes:

- Source.
- Dataset.
- Publication timestamp.
- Source URL.
- Source MD5.
- File identity.
- Ingestion timestamp.

Physical objects are associated with target-specific PostgreSQL registry entries.

## 16. Live Storage Observations

During the December 16, 2026 validation, seven registered AWS archives were independently read and verified.

| Dataset | Archive count | Verified bytes |
|---|---:|---:|
| Events | 2 | 156259 |
| Mentions | 3 | 434568 |
| GKG | 2 | 13656940 |
| Total | 7 | 14247767 |

GKG represented approximately 95.85% of the verified compressed archive volume.

This is consistent with the initial exploratory observation that GKG is comparatively large.

The sample remains insufficient for long-term capacity forecasting.

See the [Live Validation Report](ingestion/cache-aware-retry-validation.md).

## 17. Planned Silver Processing

The GDELT Silver pipeline should implement:

- Explicit dataset schemas.
- Tab-separated record parsing.
- Type validation.
- Preservation of CAMEO codes.
- Missing value normalization.
- Invalid record quarantine.
- Duplicate detection.
- Timestamp normalization.
- Historical event and mention joins.
- Document identifier matching.
- GKG field parsing.
- Provenance preservation.
- Parquet conversion.

Unresolved references should remain identifiable.

Records must not be discarded solely because their referenced event is absent from the current processing partition.

## 18. Planned Analytical Applications

### Geopolitical Monitoring

- Event classification.
- Geographic aggregation.
- Event trend analysis.
- Media coverage monitoring.
- Emerging topic detection.

### Industrial Monitoring

- Sector classification.
- Organization extraction.
- Industrial event clustering.
- Supply chain disruption signals.
- Energy-related event identification.

### Machine Learning

- TF-IDF and linear classification baselines.
- Semantic similarity.
- Document and event clustering.
- Coverage anomaly detection.
- Feature generation.

These capabilities are planned rather than currently implemented.

## 19. GDELT Interpretation Limitations

GDELT is subject to:

- Media coverage bias.
- Geographic coverage differences.
- Language-related extraction errors.
- Duplicate reporting.
- Incorrect entity extraction.
- Incorrect event classification.
- Incomplete document relationships.
- Missing values.
- Source availability interruptions.

Media attention is not equivalent to real-world event frequency or severity.

GDELT signals should be interpreted alongside additional evidence.

## 20. Eurostat — Planned Integration

Eurostat provides European economic, demographic, industrial, and energy statistics.

Potential applications include:

- Industrial production analysis.
- Sector-level economic indicators.
- Energy consumption.
- Employment.
- International trade.
- Structural economic comparisons.

Future ingestion should evaluate:

- Dataset identifiers.
- API access.
- Statistical dimensions.
- Units of measurement.
- Revision history.
- Classification systems.
- Licensing.
- Update frequency.

Eurostat datasets should retain their original statistical dimensions and provenance.

## 21. UN Comtrade — Planned Integration

UN Comtrade provides international merchandise trade statistics.

Potential applications include:

- Import and export dependency analysis.
- Supplier concentration.
- Product-level trade flows.
- Strategic resource exposure.
- Cross-country industrial relationships.

Future integration should account for:

- Reporter and partner countries.
- Product classification systems.
- Trade direction.
- Reporting period.
- Trade value and quantity.
- Missing and revised observations.
- API access restrictions.

Country-level trade dependencies do not directly establish company-specific supply chain exposure.

## 22. World Bank Open Data — Planned Integration

World Bank datasets provide economic and development indicators.

Potential applications include:

- Macroeconomic context.
- Country comparisons.
- Economic development indicators.
- Infrastructure and energy indicators.
- Long-term structural trends.

Future integration should preserve indicator definitions, units, geographic identifiers, and observation periods.

## 23. Additional Candidate Sources

Additional sources may include French and European public institutions, energy operators, industrial incident databases, and political event datasets.

Each candidate requires independent evaluation before integration.

Particular attention must be given to licensing, redistribution conditions, API limitations, and source reliability.

## 24. Future Multi-Source Integration

The future analytical architecture should combine heterogeneous sources without erasing their original semantics.

Potential shared dimensions include:

- Country.
- Geographic region.
- Industrial sector.
- Product classification.
- Organization.
- Observation period.
- Source identity.

Cross-source joins should preserve provenance and uncertainty.

Deterministic statistical observations, automatically coded media records, and model-generated interpretations must remain distinguishable.

## Historical Manifest Investigation

A complete GDELT historical manifest snapshot was analyzed
on 2026-12-16 to establish historical discovery requirements,
publication completeness, archive volume and backfill limits.

See [GDELT Historical Manifest Analysis](ingestion/gdelt-historical-manifest-analysis.md).

## 25. Next Source Integration Milestones

The next GDELT reliability milestones are:

1. Historical manifest discovery.
2. Historical backfill.
3. Publication completeness reconciliation.
4. Source availability monitoring.
5. Extended reliability testing.
6. Final reliability documentation.

Additional source collectors will be introduced after the ingestion architecture has been sufficiently validated.

## 26. Related Documentation

- [System Architecture](architecture.md)
- [ADR-004 — Independent File Ingestion](decisions/004-independent-file-ingestion.md)
- [ADR-005 — Immutable Bronze Storage](decisions/005-immutable-bronze-storage.md)
- [ADR-006 — Cache-Aware Retry Policy](decisions/006-cache-aware-retry-policy.md)
- [Cache-Aware Retry](ingestion/cache-aware-retry.md)
- [Live Validation Report](ingestion/cache-aware-retry-validation.md)