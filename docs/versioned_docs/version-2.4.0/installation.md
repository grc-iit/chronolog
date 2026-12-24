---
sidebar_position: 3
title: "Installation"
---

# Installation

## 2.1 Post-Build Installation

![High-level components](/img/HighLevelComponents.jpg)

The compute and storage boxes show an example deployment. In 2.4.0 the client sends replay requests directly to the Player and the Player sends HDF5 archive results directly to the client. The Keeper handles event recording.

### 2.1.1 Install Commands

From the build directory, execute:

```bash
make install
```

to install executables and dependencies into the default install directory (**`~/chronolog-install/chronolog`**).

## 2.2 Customizing Installation Path

The installation copies and renames `default_conf.json.in` to `conf/default_conf.json` in the installation directory by default. You can pass `-DCMAKE_INSTALL_PREFIX=/new/installation/directory` to CMake to install under `/new/installation/directory/chronolog`.
