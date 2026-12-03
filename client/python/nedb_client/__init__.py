# SPDX-FileCopyrightText: 2026 INTERCHAINED LLC
# SPDX-License-Identifier: BUSL-1.1
# NEDB · © 2026 INTERCHAINED LLC × Eth-Interchained × Vex (Claude Opus 5)

"""
nedb-client — async Python client for the nedbd HTTP API.

Usage:
    from nedb_client import NedbClient

    async with NedbClient("http://127.0.0.1:7070", db="mydb") as db:
        await db.put("blocks", "618000", {"height": 618000, "hash": "000abc"})
        rows = await db.query("FROM blocks ORDER BY height DESC LIMIT 10")
        head = await db.head()   # BLAKE2b Merkle root
"""

from .client import NedbClient, NedbError

__version__ = "30.10.901030"
__all__ = ["NedbClient", "NedbError"]
