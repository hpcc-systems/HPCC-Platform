# Initialization and installation structure and usage

## Installation and uninstallation process

### Init install

All items are installed to /opt/HPCCSystems by default (can be changed
at configure time).

Part of the install copies files to /etc/HPCCSystems. This process will
not replace files currently in the directory. It will replace files in
/etc/HPCCSystems/rpmnew.

Symlinks are installed in /usr/bin pointing to common command-line
utilities in /opt/HPCCSystems, and in /etc/init.d pointing to
initialization scripts

### Install process internals

The install-init process makes use of 3 bash functions along with the
hpcc\_common functions.

*installConfs*

:   Used to copy config files into place if they do not exist. It will
    not replacean existing file.

*installFile*

:   Copies a file from one location to another. This will replace an
    existing file and also has an option to create as a symlink instead
    of copying.

*installSSHKeys*

:   Generates a unique RSA SSH key pair for the runtime user only when no
    `~/.ssh/id_*` identity files exist, and appends the public key to
    `authorized_keys` to allow localhost SSH. Existing identities (including
    partial key pairs) are left unchanged. Existing authorization entries
    are preserved.

    This installer is included only in non-containerized builds
    (`CONTAINERIZED=OFF`). Keys are generated during package installation,
    not during the build. Multi-node installations must provision SSH trust
    between nodes separately. Previously installed shared default keys are
    not automatically replaced; administrators must rotate those keys.

Most install procedures are handled in install-init directly, but
install-init also supports sub-installs using install files that are
placed in /opt/HPCCSystems/etc/init.d/install/

The final steps of the install are to set permissions correctly for the
hpcc user, along with calling add\_conf\_settings.sh to add the
limits.conf changes.

### Init uninstall

This removes all symlinks created during the install process. This also
supports sub-installs using uninstall files that are placed in
/opt/HPCCSystems/etc/init.d/uninstall/

## Directory structure of initfiles

\- initfiles/ - Directory containing init and install based code

:   -   CMakeLists.txt - initfiles cmake file which defines
        GENERATE\_BASH macro
    -   bash-vars.in - cmake template file for bash configuration
        variables that are injected into all installed bash scripts
    -   processor.cpp - simple application used at build time to search
        and replace \#\#\#\<REPLACE\>\#\#\# in bash scripts

    \- sbin/ - Directory containing administration based scripts

    :   -   add\_conf\_settings.sh.in - used to add limits.conf settings
            on package install
        -   alter\_confs.sh - contains functions used by
            add\_conf\_settings.sh.in and rm\_conf\_settings.sh.in
        -   complete-uninstall.sh.in - script to remove package and all
            directories from platform
        -   configmgr.in - configmgr start script
        -   hpcc-push.sh.in - script to push files to servers defined in
            environment using ssh keys
        -   hpcc-run.sh.in - script to run init commands on servers
            defined in environment using ssh keys
        -   hpcc\_setenv.in - source-able file that defines hpcc env
            vars, used by init system
        -   install-cluster.sh.in - script to install platform on a
            cluster using environment file and expect
        -   keygen.sh.in - script to generate ssh keys for hpcc user
        -   killconfigmgr - script used to kill configmgr when running
            (used by configmgr start script)
        -   prerm.in - script run pre-remove of the installed DEB or RPM
        -   regex.awk.in.cmake - regex awk code used by configmgr
        -   remote-install-engine.sh.in - payload install script used by
            install-cluster.sh
        -   rm\_conf\_settings.sh.in - remove limits.conf settings on
            package uninstall

    \- etc/

    :   

        \- bash\_completion/ - contains bash completion scripts used by the bash shell

        :   -   ecl - ecl cmd completion
            -   eclagent - eclagent cmd completion
            -   eclcc - eclcc cmd completion
            -   eclplus - eclplus cmd completion

        \- DIR\_NAME/ - Directory used to generate /etc/\<DIR\_NAME\> on package install (name is important)

        :   -   environment.conf.in - environment.conf template
            -   environment.xml.in - all in one single node template
            -   genenvrules.conf - environment generation rules used by
                config wizard
            -   version.in - version file template used by configmgr and
                esp

            \- configmgr/ - Directory containing configmgr based configs

            :   -   configmgr.conf.in - configmgr config file
                -   esp.xml.in - esp config used to start the configmgr
                    esp process

    -   bin/ - Directory containing the scripts used to start and stop
        component processes

    \- componentfiles/ - Directory containing subdirectories of things used by other components/installed items

    :   -   configxml - files used by configmgr
        -   ftslave - files used by ftslace
        -   launcher - files used by the unity launcher
        -   thor - files used by thor

    \- bash/

    :   

        \- etc/

        :   

            \- init.d/

            :   -   dafilesrv.in - dafilesrv init script
                -   export-path
                -   hpcc\_common.in - common functions for hpcc scripts
                -   hpcc-init.in - hpcc-init init script
                -   hpcc-init.install - hpcc-init install script used by
                    package install
                -   hpcc-init.uninstall - hpcc-init uninstall script
                    used by package uninstall
                -   init-functions - common functions related completely
                    to init
                -   install-init.in - script used to install hpcc init
                    system on package install
                -   lock.sh - common functions related to lock files
                -   lsb-base-logging.sh - common functions related to
                    logging to terminal
                -   pid.sh - common functions related to pid files
                -   uninstall-init.in - script used to uninstall hpcc
                    init system on package uninstall

        \- sbin/ - Directory containing bash based package install sripts

        :   -   bash\_postinst.in - post install used by RPM package

            \- deb/ - Directory containing DEB specific scripts

            :   -   postinst.in - post install used by DEB package
                -   postrm.in - post remove used by DEB package

## Environment Variables

The following environment variables can be set before running hpcc-init to
control its behaviour.

| Variable | Default | Description |
|----------|---------|-------------|
| `HPCC_CONFIG` | `${CONFIG_DIR}/environment.conf` | Path to the HPCC environment config file |
| `HPCC_XMLFILE` | `${CONFIG_DIR}/environment.xml` | Path to the HPCC environment XML file |
| `HPCC_WAIT_TIME` | 120 (start), 30 (stop) | Override the number of seconds to wait when checking if a component has started or stopped. Dali defaults are 720 seconds for both start and stop; setting this variable overrides those defaults too. |

Example — use a 5-minute timeout when starting:

```bash
HPCC_WAIT_TIME=300 /etc/init.d/hpcc-init start
```
