"""Put the repo root on sys.path so `import generator` / `import observability` work."""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
