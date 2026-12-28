"""Only the P34 code from the pinned checkout imports the SDK in this process."""
import json
from pathlib import Path
import sys

legacy = Path(sys.argv[1]).resolve()
root = legacy.parent
sys.path.insert(0, str(legacy/"tests"))
from module import Client, ROOT
from p35_rollback import original, Dynamic, publish, save
import bifrost

assert ROOT == legacy and Path(bifrost.__file__).is_relative_to(legacy)
with Client(int(sys.argv[3])) as data, Client(int(sys.argv[4])) as control:
    group = original(root/"live", data, control)
    stream = Dynamic.enroll(group[0], group[1:])
    assert publish(stream, b"upgrade") == b"{bfq20:7330}:event:75706772616465:0"
    path, pin, files = save(root/"early", sys.argv[2], group)
    spec = dict(manifest=path, pin=pin, authority=group[0].log.location.hex(),
                tips=[c.current()[1] for c in group], **files)
    (root/"early.json").write_text(json.dumps(spec, default=str))
