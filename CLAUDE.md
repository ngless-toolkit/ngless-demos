# CLAUDE.md

This file gives guidance to Claude Code when working in this repository.

## What this is

This repository builds the demo archives that `ngless --download-demo NAME` fetches.
Released NGLess up to 1.6 downloads `<download-url>/Demos/NAME.tar.gz` and unpacks it into
`./NAME/`. From 1.7 the path carries a data version, `<download-url>/Demos/1.7/NAME.tar.gz`, set by a
`DEMO_DATA_VERSION` constant in `../ngless`. That change is planned and not yet made. The
unversioned archives must stay untouched, because older binaries still fetch them.
The default base URL is `https://ngless-resources.big-data-biology.org/` (`DEFAULT_BASE_URL` in
`../ngless/src/configuration.rs`), and the archives are hosted there.

Each archive holds a top-level directory named after the demo. Inside are subsampled FASTQ files
from public ENA runs and the `.ngl` script the matching tutorial uses. New demos may also ship small
references.

`demos-plan.md` is the current work plan. It is a local file, excluded from git in
`.git/info/exclude`, so don't commit it. It was written from inside the NGLess repository, so its
paths (`src/cli.rs`, `docs/sources/`, `tests/`, `pixi.toml`) are relative to `../ngless`, not to
this repository. Read it before starting demo work: it lists the planned demos and the decisions that
need the user.

## Relationship to `../ngless`

The NGLess source is at `../ngless`. It has its own `CLAUDE.md`, which covers its architecture,
tests, ChangeLog and commit rules. The demos target its **next, unreleased version**: crate 1.7.0,
language version `"1.7"`. The demo work is split between the two repositories:

- **This repository:** generating the archives, meaning downloading and subsampling reads, building
  reduced references, and writing `samples.yaml` and the scripts.
- **`../ngless`:**
  - the tutorials (`docs/sources/tutorial-*.rst`);
  - the list of valid demo names (`KNOWN` in `exec_download_demo`, `src/cli.rs`) and `--help`;
  - the `tests/demo-*` functional tests, which should hold the canonical copy of each script;
  - the `ChangeLog` and `whatsnew.rst`.

Another Claude session may be working in `../ngless` at the same time. There, stage only the files
you changed.

## Running NGLess

- **Use the binary you build, not the one on `$PATH`.** The `ngless` on `$PATH` is an old
  conda install. Build with `cargo build --release` in `../ngless`, then run
  `../ngless/target/release/ngless`.
- **External tools come from the NGLess pixi environment.** These are bwa, samtools, minimap2,
  megahit and prodigal. Run commands as
  `pixi run --manifest-path ../ngless/pixi.toml --environment default <cmd>`.
- **Test an archive before it is uploaded** by serving or pointing at a local copy:
  `NGLESS_DOWNLOAD_BASE_URL=<url-or-dir> ngless --download-demo NAME`. The base URL must contain a
  `Demos/` subdirectory.

## Writing scripts for language version 1.7

- **Script files must start with `ngless "1.7"`.** Any other version is a hard error, which is why
  the old scripts here (`ngless "1.1"`) no longer run.
- **Built-in modules are imported at `version "1.7"`,** for example
  `import "parallel" version "1.7"`.
- **Gene catalogs come from GMGCv1.** Import it with `import "gmgc" version "1.0"` and use the
  habitat subcatalogs, such as `gmgc:human-gut` and `gmgc:marine`, not IGC and OM-RGC. The
  demos ship a reduced subset of these and load it with `map(fafile=...)` and
  `count(functional_map=...)`.
  - The annotation columns follow emapper 1: `KEGG_ko`, `eggNOG_OGs` (not IGC's `eggNOG_OG`) and
    `Gene_Ontology_terms`.
  - Keep GMGC gene names unchanged in the subsets.
- **The `motus` module is gone.** Taxonomic profiling now goes through the external mOTUs module.
- **Prefer a `samples.yaml`** with `load_sample_list` and `run_for_all_samples` over
  `readlines` with `lock1` and `load_mocat_sample`. The YAML format is described in
  `../ngless/docs/sources/yaml-list.md`.
- **Name files so `load_fastq_directory` can pair them.** The name must end in `.fq` or `.fastq`,
  plus an optional `.gz`, `.bz2` or `.xz`. Before that comes `.1`/`.2`, `_1`/`_2` or `_F`/`_R`.
  The current ocean archive breaks this rule (`ERR599133_1.fastq.gz.short.fq.gz`), so its reads load
  as single-end.
- **Check every script with `ngless -n` and then run it end to end** with the built binary before
  calling a demo done.

## Building archives

- **`jugfile.py` drives the build,** using [jug](https://jug.readthedocs.io). Run `jug execute`,
  and use `jug status` to see progress. It streams each ENA FASTQ, keeps the first `NR_READS`
  reads and copies the demo script in.
- **Output and jug state are gitignored,** as are the demo directories and `jugfile.jugdata/`.
  Keep it that way: commit only the recipes, never data.
- **Archives must be reproducible from this repository.** Every input comes from a public
  accession or a script here, and the sample-to-run mapping lives in the jugfile.
- **Known problems with the current jugfile:**
  - The `gut-short` archive that is hosted now uses `SAMN05615096`–`SAMN05615098`
    (SRR4052021, SRR4052022 and SRR4052033, from PRJNA339914). The jugfile lists different samples
    (ERR2227xxx).
  - In the `ocean-short` entry, `SAMEA2621229` and `SAMEA2621033` both point at ERR594391.
    The hosted archive has ERR594355 for `SAMEA2621229`.
- **Use the HPC cluster for large one-off jobs.** Mapping the demo reads against a GMGC habitat
  subcatalog, to choose the genes to ship, is one such job. This workstation has about 30 GB of
  RAM and little free disk.
- **Keep the demos small.** The quickstart should run in about 2 minutes in under 2 GB of RAM.
  The other demos should run on a laptop, so they never need a full catalog by default.
- **Build tarballs locally and ask the user before uploading anything.** Uploading publishes
  them to every NGLess user.

## Commits

Use the same subject tags as NGLess: `NEW`, `ENH`, `FIX`, `DOC`, `TST`, `RFCT`, `MIN`.
