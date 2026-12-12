# Build the user guide

From the repository root, run the same check as the docs workflow with
Cargo and uv installed.

```sh
uv run --locked --project docs python docs/build.py
```

The build runs `docs/public/sqlite_hex.py` through the Rust CLI and
expects a value mismatch. It writes the HTML report to
`docs/public/sample-report.html` and builds the guide in `docs/.site`.
The generated report and site stay out of Git.

After the first build, preview edits locally.

```sh
uv run --locked --project docs zensical serve -f docs/mkdocs.yml
```

Edit pages in `docs/public/` and navigation in `docs/mkdocs.yml`.
The Rust API overview comes from `docs/public/sessions.md`. Run
`cargo test --locked --doc --all-features` when you change its examples.
