# BullMQ Lua Scripts Attribution & License

The 64 command scripts in this directory (`*.lua`) and the 72 helper scripts in `includes/` are copied **byte-for-byte unmodified** from official **[BullMQ](https://github.com/taskforcesh/bullmq)** releases (current version recorded in [`BULLMQ_VERSION`](BULLMQ_VERSION); checksums in [`BULLMQ_LUA_SHA256SUMS`](BULLMQ_LUA_SHA256SUMS)) by **[Taskforce.sh](https://taskforce.sh)** and the BullMQ community.

- **Zero modifications policy**: Upstream BullMQ scripts in `lua/` and `lua/includes/` are never edited directly. `LuaScriptManager` resolves `--- @include "..."` directives at load time.
- **Sync & verify**: Run `./scripts/sync-bullmq-lua.sh <version>` to upgrade to a new BullMQ release, or `./scripts/sync-bullmq-lua.sh --verify` to verify byte-for-byte parity.
- **OxMQ extensions**: Custom OxMQ extension scripts (Apache 2.0) live separately in [`extensions/`](extensions/OXMQ_EXTENSION_SCRIPTS.md).

BullMQ is licensed under the **MIT License**:

```text
The MIT License (MIT)

Copyright (c) 2019-present Taskforce.sh Inc.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

OxMQ is profoundly grateful to the BullMQ community and Taskforce.sh for their world-class engineering and stewardship of Redis-based job queues.
