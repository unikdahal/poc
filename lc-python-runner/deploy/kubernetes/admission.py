"""Compile the reviewed worker image map into a namespace-scoped admission policy."""
import json
from pathlib import Path
import re
import sys


def render(config):
    if config["namespace"] != "lc-workers" or not config["images"]:
        raise ValueError("expected a nonempty lc-workers policy")
    refs = []
    for digest, ref in config["images"].items():
        if not (re.fullmatch(r"sha256:[a-f0-9]{64}", digest) and
                re.fullmatch(r"[a-z0-9][a-z0-9.:-]*/[a-z0-9._/-]+@" + re.escape(digest), ref)):
            raise ValueError("image must match its manifest digest")
        refs.append(ref)
    template = Path(__file__).with_name("admission.yaml.in").read_text()
    return template.replace("APPROVED_IMAGES", json.dumps(sorted(refs)))


if __name__ == "__main__":
    print(render(json.loads(Path(sys.argv[1]).read_text())))
