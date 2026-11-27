############################################################################
# gdbrpc/monitor/__main__.py
#
# SPDX-License-Identifier: Apache-2.0
#
# python -m gdbrpc.monitor
#
############################################################################

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
