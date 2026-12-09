This directory contains files relating to the installation and initialization of the
HPCC Platform.

Details of the installation and initialization processes are found in the
`HPCC Installation and Initialization Documentation`_.

.. _HPCC Installation and Initialization Documentation: DOCUMENTATION.rst

The installer preserves existing SSH keys. When no ``id_*`` files exist, it
generates a key pair and appends the public key to ``authorized_keys`` under the
runtime account's UID. New identities are staged until authorization and
permissions succeed, so a failed setup can be retried.
The runtime account must own and be able to write its
home directory; the installer does not repair home-directory ownership as root.
