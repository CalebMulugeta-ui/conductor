import filecmp
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

import gen_proto  # noqa: E402


def test_committed_stubs_match_the_proto_files(tmp_path):
    """The stubs are committed; regenerating them from conductor-proto must give identical files."""
    gen_proto.generate(tmp_path)
    generated = tmp_path / "conductor" / "v1"
    committed = ROOT / "src" / "conductor" / "v1"
    names = sorted(p.name for p in generated.iterdir())
    match, mismatch, errors = filecmp.cmpfiles(generated, committed, names, shallow=False)
    assert mismatch == [] and errors == [], "stale stubs; run: python scripts/gen_proto.py"
