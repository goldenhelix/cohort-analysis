#!/usr/bin/env python3
"""
Shared utilities for the Cohort Allele Frequency workflow scripts.
"""

import json
import os
import re
import select
import subprocess
import sys


def get_source_coord_sys_id(source_path, gautil_path):
    """Read the coordSysId of a source file via ``gautil schema``.

    Returns the coordSysId string, or None if it could not be determined (the
    caller should treat None as "unknown" rather than as a mismatch).
    """
    try:
        result = subprocess.run(
            [gautil_path, "schema", source_path],
            capture_output=True,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, OSError) as e:
        print(f"Warning: could not read schema for {source_path}: {e}", file=sys.stderr)
        return None

    try:
        schema = json.loads(result.stdout)
    except json.JSONDecodeError as e:
        print(f"Warning: could not parse schema for {source_path}: {e}", file=sys.stderr)
        return None

    coord_sys_id = schema.get('coordInfo', {}).get('coordSysId')
    return coord_sys_id or None


def normalize_coord_sys_id(coord_sys_id):
    """Normalize a coordSysId for comparison.

    Trims whitespace around the comma-separated parts and treats the deprecated
    ``GRCh_37`` build as equivalent to ``GRCh_37_g1k`` (matching the server-side
    workspace assembly normalization).
    """
    if not coord_sys_id:
        return ""
    parts = [p.strip() for p in coord_sys_id.split(',')]
    if parts and parts[0] == "GRCh_37":
        parts[0] = "GRCh_37_g1k"
    return ",".join(parts)


def coord_sys_ids_match(a, b):
    """Return True if two coordSysId strings refer to the same assembly."""
    return normalize_coord_sys_id(a) == normalize_coord_sys_id(b)


def get_env_or_error(var_name):
    """Get environment variable or exit with error."""
    value = os.environ.get(var_name)
    if value is None:
        print(f"Error: Environment variable {var_name} is not set", file=sys.stderr)
        sys.exit(1)
    return value


def parse_bool(value, default=False):
    """Parse a CLI string into a bool. Argparse passes values through as strings
    when they come from workflow-shell interpolation, so we normalize here."""
    if value is None or value == "":
        return default
    return str(value).strip().lower() in ("1", "true", "yes", "on")


# Recognized VCF input extensions for cohort scanning. Callers such as DRAGEN
# emit genomic VCFs as ".gvcf.gz"; joint/plain VCFs use ".vcf.gz"; either kind
# may also be left uncompressed. All four are valid inputs.
VCF_SUFFIXES = (".vcf.gz", ".gvcf.gz", ".vcf", ".gvcf")

# The subset that is bgzip-compressed and therefore expected to carry a tabix
# ".tbi" index alongside it. Uncompressed inputs have no index to check for.
BGZF_VCF_SUFFIXES = (".vcf.gz", ".gvcf.gz")


def is_vcf_input(name):
    """True if `name` is a (g)VCF input we should ingest (compressed or not)."""
    return str(name).endswith(VCF_SUFFIXES)


def is_bgzf_vcf(name):
    """True if `name` is a bgzip-compressed (g)VCF (expected to have a .tbi)."""
    return str(name).endswith(BGZF_VCF_SUFFIXES)


_SLUG_SPACE_RE = re.compile(r"\s+")
_SLUG_STRIP_RE = re.compile(r"[^a-z0-9_\-]")
_SLUG_COLLAPSE_RE = re.compile(r"_+")


def slugify(name):
    """Produce a filesystem- and metadata-safe identifier from a human name.
    Used to derive series_name from cohort_name when the user leaves
    series_name blank on the workflow form."""
    s = str(name).strip().lower()
    s = _SLUG_SPACE_RE.sub("_", s)
    s = _SLUG_STRIP_RE.sub("", s)
    s = _SLUG_COLLAPSE_RE.sub("_", s)
    return s.strip("_-")


_SERIES_RE = re.compile(r'"seriesName"\s*:\s*"([^"]+)"')
_VF_SOURCE_RE = re.compile(
    r'"name"\s*:\s*"([^"]+? Variant Frequencies(?:\s*\(\d+\s*Samples?\))?)"'
)
_COHORT_NAME_RE = re.compile(
    r"^(.+?) Variant Frequencies(?:\s*\(\d+\s*Samples?\))?$"
)


def scrape_cohort_identity(tsf_path, gautil_path):
    """Recover (cohort_name, series_name) from a cohort allele-frequency TSF.

    series_name is stored directly in the TSF's sourceMeta. cohort_name is
    reconstructed from the cohort source field's name, which has the form
    "{cohort_name} Variant Frequencies (N Samples)" (the " (N Samples)" suffix
    is added by gautil's additiveCountAlleles step at merge time).

    The schema JSON can contain an embedded HTML blob with unescaped characters
    that break strict JSON parsing, so we grep the raw text instead of parsing.
    """
    raw = subprocess.run(
        [gautil_path, "schema", tsf_path],
        capture_output=True, text=True, check=True,
    ).stdout
    s_match = _SERIES_RE.search(raw)
    if not s_match:
        sys.exit(
            f"Error: TSF {tsf_path!r} does not declare a seriesName. "
            "Does not appear to be a cohort allele-frequency track."
        )
    series_name = s_match.group(1)

    n_match = _VF_SOURCE_RE.search(raw)
    if not n_match:
        sys.exit(
            f"Error: TSF {tsf_path!r} has no 'X Variant Frequencies' source. "
            "Does not appear to be a cohort allele-frequency track."
        )
    c_match = _COHORT_NAME_RE.match(n_match.group(1))
    if not c_match:
        sys.exit(
            f"Error: unexpected source-name format in {tsf_path!r}: "
            f"{n_match.group(1)!r}. Cannot recover cohort_name."
        )
    return c_match.group(1), series_name


def run_process_with_filtered_output(command, filter_warnings=None):
    """
    Run a subprocess and stream output in real-time with optional filtering.

    Args:
        command: List of command arguments to execute
        filter_warnings: Optional list of strings to filter from stderr

    Returns:
        int: Return code from the process

    Raises:
        SystemExit: If process fails with non-zero return code
    """
    if filter_warnings is None:
        filter_warnings = []

    process = subprocess.Popen(
        command,
        stderr=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        bufsize=1  # Line buffered
    )

    # Stream output in real-time from both stdout and stderr
    streams = {
        process.stdout: sys.stdout,
        process.stderr: sys.stderr
    }

    while process.poll() is None or any(streams):
        # Wait for any stream to be readable
        readable, _, _ = select.select(list(streams.keys()), [], [], 0.1)

        for stream in readable:
            line = stream.readline()
            if line:
                if stream == process.stderr:
                    # Filter out specified warning messages
                    should_print = True
                    for filter_str in filter_warnings:
                        if filter_str in line:
                            should_print = False
                            break
                    if should_print:
                        print(line, end='', file=streams[stream])
                else:
                    print(line, end='', file=streams[stream])
            else:
                # Stream closed
                streams.pop(stream)

    return_code = process.wait()
    if return_code != 0:
        print(f"Error: Command failed with return code {return_code}", file=sys.stderr)
        sys.exit(return_code)

    return return_code
