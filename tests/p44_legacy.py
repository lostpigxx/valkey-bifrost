"""Create the first publication, its original SDK journals and W35 using only the baseline."""
import json

from p39_legacy import root, spec
from bifrost_checkpoint import Witness

w = Witness(root/"witness")
opened = w.initialize(next(iter(spec["controls"])))
assert opened["state"]["format"] == "W35"
(root/"w35.json").write_text(json.dumps(opened))
