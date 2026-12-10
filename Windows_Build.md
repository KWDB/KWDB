# Windows 平台编译 KWDB 方法

总述: 在 Windows 平台上编译 KWDB，依赖于在 Windows 中部署 MSYS2 环境，并在环境中进行必要的配置，进而进行编译。由于MSYS2中各种工具表现随着版本和基础平台有细微变化，所以此文档中使用的某些工具版本做出了固化，这并不意味着仅能使用这些版本，而是为了避免有兴趣在 Windows 平台进行 KWDB 开发和调试的贡献者在基础环境中踩坑。


## MSYS2环境准备
在准备用做 KWDB 开发的 Windows 中，最好不要存在 Cygwin 等其它开发环境。

### MSYS2安装

（1）请在 MSYS2 的官方网站或镜像下载 `msys2-base-x86_64-20250830` 版本（其它版本也可以，但是后续编译运行中可能遇到此文档未覆盖的问题），下载后放在某个目录下。

下载地址可参考：https://mirror.umd.edu/msys2/distrib/x86_64/msys2-base-x86_64-20250830.sfx.exe

（2）在 Windows 命令行中执行这个自解压文件，或者双击它，它执行完毕后会在当前目录创建 msys2 目录并把所有二进制解压到该目录下

（3）进入 msys2 目录，执行名称为`mingw64.exe`的二进制程序, 进入 MSYS2 命令行，当出现 `Initial setup complete. MSYS2 is now ready to use.`后， MSYS2 环境自配置完毕，后续进入开发环境仍然点击这个二进制文件。

### MSYS2配置
MSYS2 默认不会配置用户的 `$HOME` 目录, 可以先给自己创建一个默认 `$HOME` 目录:
```Bash
export HOME=/home/$USER
mkdir -p /home/$USER/go/src/gitee.com/

```
之后请配置用户目录下的`.bashrc, .ssh`目录以及秘钥等必要的信息, 为了后面的开发方便,建议把下面内容写入 `.bashrc` (如果默认使用bash的话)
```Bash
export HOME=/home/$USER
export CMAKE_GENERATOR="Unix Makefiles"
export CMAKE_C_COMPILER="/mingw64/bin/gcc.exe" 
export CMAKE_CXX_COMPILER="/mingw64/bin/g++.exe" 

```

### 依赖包安装

在进入 MSYS2 的 Shell 环境后，执行下面命令安装需要的工具:

```Bash

pacman -S --noconfirm msys/make msys/git  msys/openssl msys/openssl-devel msys/patch msys/ncurses-devel msys/libedit-devel  mingw-w64-x86_64-gdb mingw-w64-x86_64-toolchain mingw-w64-x86_64-dlfcn mingw-w64-x86_64-gflags mingw-w64-x86_64-crypto++  mingw-w64-x86_64-gss mingw-w64-x86_64-nodejs msys/automake1.18 msys/libtool msys/autoconf mingw64/mingw-w64-x86_64-diffutils mingw-w64-ucrt-x86_64-jsoncpp mingw-w64-x86_64-geos

# 由于可使用的 cmake 版本较低, 依赖较低版本的 libjson 库
cp /ucrt64/bin/libjsoncpp-26.dll /ucrt64/bin/libjsoncpp-25.dll 

```

在 MSYS2 官方镜像中手动下载 `mingw-w64-x86_64-go-1.25.5-1-any.pkg.tar.zst` 和 `mingw-w64-ucrt-x86_64-cmake-3.29.6-1-any.pkg.tar.zst` 使用如下命令安装:

```Bash
pacman -U mingw-w64-x86_64-go-1.25.5-1-any.pkg.tar.zst mingw-w64-ucrt-x86_64-cmake-3.29.6-1-any.pkg.tar.zst

export GOROOT=/mingw64/lib/go
export PATH=$GOROOT/bin:$PATH
go env -w CGO_ENABLED=1
go env -w GO111MODULE=off

```
为了后续开发方便, 建议把这些配置写入 ``$HOME/.bashrc`
```Bash
export KWDB_DIR=$HOME/go/src/gitee.com/kwbasedb
export GOROOT=/mingw64/lib/go
export PATH=$GOROOT/bin:$PATH:$KWDB_DIR/bin:$HOME/go/bin:$KWDB_DIR/kwbase:$KWDB_DIR/kwbase/bin
alias cmake=/ucrt64/bin/cmake.exe
```


## 编译 KWDB


```Bash
cd /home/$USER/go/src/gitee.com/

git clone https://gitee.com/kwdb/kwdb.git kwbasedb

cd kwbasedb
git submodule sync
git submodule update --init --recursive

mkdir build
cd build

export CMAKE_GENERATOR="Unix Makefiles"
export CMAKE_C_COMPILER="/mingw64/bin/gcc.exe" 
export CMAKE_CXX_COMPILER="/mingw64/bin/g++.exe" 

/ucrt64/bin/cmake .. -DWITH_TESTS=OFF  -DCMAKE_BUILD_TYPE=Debug  

# default shell 'sh' might not work well on Windows
make SHELL="bash" -j6 install

```

### 运行

### 在开发环境中运行

执行上面命令后, 生成的二进制文件会被安装到 $KWDB_DIR/install/bin 目录下。之后运行 KWDB , 使用方式与 Linux 没有任何差异。 如果希望将 KWDB 的可执行文件复制到其它目录下，例如 `D:\kwdb` ，注意需要把 `libcommon.dll` 和 `kwbase.exe` 一同复制。

在命令行窗口中启动 kwdb , 如果遇到 Windows 阻止网络访问, 选择允许其执行

```Bash
D:\kwdb\kwbase.exe start-single-node --insecure --listen-addr=0.0.0.0:26257 --http-addr=0.0.0.0:8080 --store=D:\kwdb\data
```


### 开发环境之外的Windows原生环境中运行

如果在 MSYS2 环境之外运行 KWDB ，例如在 Windows 的命令行中直接运行，需要确保`$MSYS2/mingw64/bin` 和 `kwbase.exe` (以及依赖的dll文件) 在 `$PATH` 中, 并且是比较靠前的位置, 否则可能会有大量各种库找不到的报错。 或者干脆重置`$PATH`变量,仅包括开发环境中的`$MSYS2/mingw64/bin`目录以及`kwbase.exe`所在目录，例如:

```SQL
set PATH=D:\msys64\mingw64\bin:D:\kwdb
```

另外, KWDB 运行时对 Go 基础环境有依赖,需要从 Go 的官方网站下载 Windows 版的 Go 运行时包(名称类似于`go1.21.13.windows-amd64.zip`).

然后其解压缩到一个目录下, 例如`D:\Go`, 在 Windows 系统中设置一个系统环境变量 `GOROOT=D:\Go`, 或 Windows 中启动命令行`cmd.exe`, 进入命令行后在当前窗口临时设定这个变量,再启动 KWDB,例如

```Plain Text
set GOROOT=D:\Go
D:\kwdb\kwbase.exe start-single-node --insecure --listen-addr=0.0.0.0:26257 --http-addr=0.0.0.0:8080 --store=D:\kwdb\data
```
