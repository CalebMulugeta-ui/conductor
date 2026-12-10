"""Regenerates the gRPC stubs in src/conductor/v1 from conductor-proto (the single source of truth).

Usage:  python scripts/gen_proto.py [output_dir]

The stubs are committed so `pip install` needs no protoc. tests/unit/test_generated_stubs.py regenerates
them into a temp dir and fails if they differ from the committed ones, so they can't silently drift.
"""
import pathlib
import sys

from grpc_tools import protoc

ROOT = pathlib.Path(__file__).resolve().parents[1]
PROTO_DIR = ROOT.parent / "conductor-proto" / "src" / "main" / "protobuf"


def generate(out_dir: pathlib.Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    protos = sorted(p.relative_to(PROTO_DIR).as_posix() for p in (PROTO_DIR / "conductor" / "v1").glob("*.proto"))
    # The proto package path conductor/v1 becomes the Python package conductor.v1, inside this SDK's package.
    args = ["protoc", f"-I{PROTO_DIR}", f"-I{pathlib.Path(protoc.__file__).parent / '_proto'}",
            f"--python_out={out_dir}", f"--pyi_out={out_dir}", f"--grpc_python_out={out_dir}", *protos]
    if protoc.main(args) != 0:
        raise SystemExit("protoc failed")


if __name__ == "__main__":
    generate(pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "src")
