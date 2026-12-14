# Security policy

Report a vulnerability privately, through GitHub's private vulnerability reporting: the
**Security** tab of this repository, **Report a vulnerability**. Do not open a public issue.

Say what is affected (a commit or release), how to reproduce it, and what an attacker gains. We
acknowledge a report within three working days and keep you told until it is fixed and released.

In scope: the node (`crates/`), its wire protocol and storage formats, and the SDKs (`clients/`).
A loss of acknowledged data, a write accepted from an unauthenticated peer, or a crafted frame that
crashes a node are security issues, as well as the usual ones.
