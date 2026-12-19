# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository overview

This is **not a single application** — it's a personal collection of independent scripts written for payments-industry contract/full-time work. There is no root build, no shared package.json/requirements.txt, and no test suite anywhere in the repo. Each subdirectory below is its own self-contained tool; treat them as unrelated projects that happen to share a repo.

- `Contract-FullTime/wip-t1pagos-sdk/node-js/` — **the main actively-developed codebase.** A pnpm-managed collection of Node.js CLI scripts that call the T1Pagos/ClaroPagos payments REST API.
- `Contract-FullTime/cybersource-rest-samples-python/` — a trimmed, vendored copy of CyberSource's official `cybersource-rest-samples-python` GitHub repo (plain committed files, not a submodule), kept for reference plus one actively-modified script.
- `python-scripts/` — standalone Python CLI utilities for Excel/CSV wrangling (no package manager, no shared modules between them).
- `cpp-scripts/` — C++ rewrites of specific Python scripts, used when a pandas equivalent is too slow on very large CSVs.
- `Independent-Contractor/` — placeholder for independent-contractor-side scripts (currently empty).

## Contract-FullTime/wip-t1pagos-sdk/node-js

### Running

```bash
cd Contract-FullTime/wip-t1pagos-sdk/node-js
pnpm install                      # pnpm-lock.yaml is present; use pnpm, not npm/yarn
pnpm run <alias> -- <args>        # the `--` is required to pass args through to the script
# or equivalently:
node <script>.js --help           # every script supports -h/--help and documents its own args
```

Configuration lives in a gitignored `.env` in this directory. **`.env.example` is stale** — several scripts read env vars that aren't listed there (e.g. `APIcancelBaseURL`, `APIrefundBaseURL`, `Webhook_URL`, `claroPayAdmin_token`, `custBase_URL`, `T1WalletAdmin_Token`, `id_list`). Before wiring up a new environment or adding a script, `grep -oP 'process\.env\.\w+' *.js | sort -u` to get the real, current list rather than trusting the example file.

### Script reference

Each `package.json` alias maps to one script; they are independent CLI entry points, not modules of a larger app:

| Alias | Script | Purpose |
|---|---|---|
| `pay-report` | `apiToExcel.js` | Bulk GET transaction details by UUID → Excel, using a large predefined dot-path → Spanish-header column mapping |
| `fraud-screen` | `transactionEvaluation-T1Score.js` | Fires synthetic ClaroScore/T1Score risk-evaluation transactions from an Excel of email/phone + boolean config columns |
| `fraud-verify` | `verify-T1Score.js` | Checks emails/phones against one or more T1Score verification lists |
| `pay-sync` | `apiSync.js` | PATCH-resyncs a batch of transactions by UUID |
| `pay-webhooks` | `apiWebhook.js` | PATCH-resends webhooks for a batch of transactions by UUID (near-identical to `apiSync.js`, different endpoint) |
| `pay-cancel` | `apiCancel.js` | POSTs cancellation requests for a batch of cargos (idCargo + montoTotal) |
| `pay-refund` | `apiRefund.js` | POSTs refund requests for a batch of cargos; also requires merchant UUID since it's an admin-scoped call |
| `order-uuids` | `getUUIDs.js` | Looks up cargo/order UUIDs and payment details by external ID |
| `stp` | `sendAbono.js` | Sends SPEI/STP bank transfers ("abonos"); merges CSV rows with a fixed set of required constant fields (empresa, tipoPago, etc.) |
| `db-split` | `excelDocSplit.js` | Splits a large `.xlsx` into row-count batches |
| `customer-id` | `custUUID.js` | Looks up customer records by UUID |
| `delete-customer` | `custDel.js` | DELETEs customer records by UUID |

### Conventions shared across these scripts

- **Env-driven config**: each script pulls its own token/base-URL pair from `process.env` via `dotenv`, and validates they're set before doing anything (exits with an error message naming the missing var).
- **CLI shape**: input file path required, output path optional (auto-generated with a timestamp next to the input file if omitted), `-h`/`--help` always supported.
- **I/O pattern**: read rows from CSV (`csv-parser`) or Excel (`xlsx`), hit one axios call per row with a small delay between requests, accumulate a per-row result (data or error message), write everything back out at the end via `xlsx` or `csv-writer`.
- **Nested key extraction**: `apiToExcel.js`, `custDel.js`, `custUUID.js`, and `getUUIDs.js` each carry their own copy of the same recursive `extractNestedKeys` helper plus a `keysToExtract`/`columnMapping` pair for flattening nested JSON (dot-path notation, e.g. `data.transaccion.datos_pago.pan`) into flat Excel columns with Spanish headers. This logic is duplicated, not shared — a fix or bug in one copy likely needs to be applied to the others too.

## python-scripts

Independent, single-file CLI scripts (argparse-based, no `requirements.txt` — dependencies are `pandas` + `openpyxl`, plus `xlrd` for legacy `.xls`). Run directly: `python3 <script>.py --help`. No shared modules between them — helpers like `read_file`/`write_file` are copy-pasted per script where needed.

Purposes: filtering/exporting large CSV or Excel files (`data_processing.py`, `filter_and_extract.py`), diffing/matching rows between two files by key columns — including a hierarchical primary-key → phone → date-tolerance fallback strategy for deduplicating near-matches (`hierarchical_key_match.py`, `remove_mismatching_rows.py`, `excel_matcher.py`, `sort_excel_rows.py`), pulling fields out of JSON blobs stored in spreadsheet cells (`extract_json_fields.py`, `json_data_extractor.py`), stripping Spanish accents for consistent matching (`tilde_remover.py`), and Telcel response-message analysis (`res_messages_analysis.py`).

## cpp-scripts

`remove-mismatching-rows.cpp` is a from-scratch C++ port of `python-scripts/remove_mismatching_rows.py` (same CLI: `input1.csv input2.csv output.csv --keys col1,col2`), used when the pandas version is too slow on very large files. No build system — compile directly:

```bash
g++ -std=c++17 -O3 -o remove_mismatching_rows remove_mismatching_rows.cpp
```

If similar performance rewrites are added later, follow this same pattern (single self-contained `.cpp` file, CLI-compatible with its Python counterpart).

## Contract-FullTime/cybersource-rest-samples-python

This tree is intentionally kept minimal — the root `.gitignore` excludes most of the vendored `samples/` subdirectories (only `RiskManagement/`, `FlexMicroform/`, `networkToken/`, `PayerAuthentication/`, `Payments/`, and `RecurringBillingSubscriptions/` are kept) and further ignores `Configuration.py`/`Configuration.bak` (CyberSource credentials) and a couple of one-off files under `RiskManagement/DecisionManager/`. Treat this directory as vendored reference code from CyberSource's SDK, **except**:

- `samples/RiskManagement/DecisionManager/V3dm-testing.py` is a custom, actively-maintained batch script (not from upstream): it reads an Excel file of transactions, screens each through CyberSource's Decision Manager fraud API (`create_bundled_decision_manager_case`), and writes results plus per-call response time to CSV in resumable batches. It expects a local `data/Configuration.py` (gitignored) with CyberSource credentials — see the CyberSource SDK docs referenced in this directory's `README.md` for its shape.
