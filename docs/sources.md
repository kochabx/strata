# 来源、路径映射与预览

[文档导航](README.md) · [项目首页](../README.md)

来源 `name` 是全局逻辑命名空间，同一个配置文件内不能重复；多个机器可以使用相同来源名，并配置各自的本地 `path`。同一来源、同一归档名称的文件视为同一个逻辑文件（由 `store` 映射生成，默认使用来源内相对路径），各机器产生的归档都进入这个文件的版本历史。机器 ID 保留生产者信息，并用于每个生产者的归档幂等处理。

每台机器的来源路径必须为绝对路径且互不重叠，`path` 可以指向普通文件或目录。目录来源递归扫描；文件来源只处理该文件，归档相对名称使用文件名。扫描仅发现普通文件（包含空文件），跳过符号链接和特殊文件；显式路径经过边界校验和内部目录别名归一化，避免同一文件重复处理。默认归档名称保留完整相对路径，可通过 `store.group` 映射，不要求文件名包含日期，也不要求第一层目录表示应用。

例如启用 zstd、来源 `logs` 的目录路径为 `/data/log`，文件 `/data/log/myapp/pod/server.log` 保存为 `source=logs`、`name=myapp/pod/server.log`，对象键为 `logs/myapp/pod/<指纹>.server.log.zst`。查重使用数据库字段，不解析对象键。

未配置 `display` 时，默认提取原始相对路径的第一层目录作为展示分组，根目录文件及单文件来源使用来源 `name`；未配置 `store` 时，默认从完整文件路径中去除来源 `path` 前缀。来源为 `logs`、目录路径为 `/data/log` 时，默认效果相当于：

```yaml
# 来源 name 为 logs、path 为 /data/log 时的目录默认效果；两个分组均可省略。
display:
  match: '^([^/]+)/'
  group: '${1}'
store:
  match: '^/data/log/(.*)$'
  group: '${1}'
```

存储、查询、恢复和合并统一使用 `store.group` 生成的归档名称。默认映射去除 `path` 前缀后保留其下目录结构；单文件来源保留文件名，因此默认效果与未引入 `store` 时一致。显式配置的展示或存储规则保持不变。

`display.group` 单独配置时为固定分组；搭配 `display.match` 时，正则匹配来源内完整相对路径（分隔符 `/`），`group` 使用 `$1`、`$2` 或 `${1}` 替换捕获组。例如 `match: '^([^/]+)/([^/]+)/'` 配合 `group: '${1}_${2}'`，将 `nginx/prod/access.log` 分组为 `nginx_prod`。只取第一个匹配的捕获结果，不拼接未匹配的路径部分。

展示规则的正则未匹配或替换结果为空时，分组回退到来源名。`display.match` 必须搭配非空 `group`，非法正则会在加载时拒绝。`display.group` 和 `store.group` 中的数字捕获组不参与环境变量展开；两个字段仍支持 `${ENV_VAR}`，其他字段保持标准 `os.ExpandEnv` 行为。展示分组在归档时保存，不改变相对路径、对象键或恢复路径，也不重写历史记录。

### 默认路径映射示例

对于文件 `/data/log/crm/crm-123/request/app.log`，来源名为 `logs`，省略 `display` 和 `store` 并启用 zstd 时：

| `sources[].path` | 展示分组 | 归档名称（查询使用） | 对象 key |
| --- | --- | --- | --- |
| `/data/log` | `crm` | `crm/crm-123/request/app.log` | `logs/crm/crm-123/request/<指纹>.app.log.zst` |
| `/data/log/crm` | `crm-123` | `crm-123/request/app.log` | `logs/crm-123/request/<指纹>.app.log.zst` |
| `/data/log/crm/crm-123/request/app.log` | `logs` | `app.log` | `logs/<指纹>.app.log.zst` |

恢复路径为 `<output>/<来源名>/<归档名称>`，自动解压后不保留程序添加的指纹和 `.zst` 后缀。未启用压缩时，对象 key 不添加 `.zst`。自定义 `store` 时，表中的归档名称及其派生路径随映射结果变化，展示分组仍按原始相对路径计算。

### 展示分组示例

以下配置均位于单个来源的 `display` 下：

```yaml
# 固定分组
display:
  group: backups
```

```yaml
# 第一层目录：demo/app.log → demo；根目录 app.log → 来源名
display:
  match: '^([^/]+)/'
  group: '$1'
```

```yaml
# 前两层目录：nginx/prod/access.log → nginx_prod
display:
  match: '^([^/]+)/([^/]+)/'
  group: '${1}_${2}'
```

`display.match` 用于提取展示分组；同级 `match.include/exclude` 用于决定文件是否上传，二者互不替代。`sources[].path` 支持绝对目录路径或单个普通文件路径。例如只归档 `/root/test/app.log`：

```yaml
sources:
  - name: logs
    path: /root/test/app.log
```

此时归档名称为 `app.log`，对象键为 `logs/<指纹>.app.log[.zst]`；包含、排除和展示正则均匹配该文件名，恢复到 `<output>/logs/app.log`。目录来源仍保留完整相对路径。

### 存储路径与归档分组

`store` 与 `display` 独立配置。`store.match` 匹配完整的原始文件路径（绝对路径），`store.group` 生成用于存储、查询、恢复和合并的完整相对名称，包含文件名。单文件来源同样匹配完整文件路径。

```yaml
sources:
  - name: logs
    path: /data/log
    display:
      match: '^([^/]+)/'
      group: '$1'
    store:
      match: '^/data/log/([^/]+)/([^/]+)/(.*)$'
      group: '${2}/${1}/${3}'
    compression: 3
```

文件 `/data/log/crm/pod/app.log` 的展示分组为 `crm`，归档名称为 `pod/crm/app.log`，对象键为 `logs/pod/crm/<指纹>.app.log.zst`。查询使用 `--file pod/crm/app.log`，恢复到 `<output>/logs/pod/crm/app.log`。文件指纹仍通过原始文件采样生成，不受名称映射影响；指纹和压缩后缀由程序添加，不写入模板。

对于 `path: /data/log`，只去掉其中第一层目录可以使用 `match: '^/data/log/[^/]+/(.*)$'`、`group: '$1'`。自定义规则不会先裁剪 `path`：例如扫描 `/data/log/crm`，仍可用 `match: '^/data/log/(.*)$'` 保留 `crm` 这一层。仅设置 `store.group` 时使用固定归档名称；省略 `store` 时应用默认映射，自定义正则未匹配时回退到原始相对路径。映射结果必须是非空、安全的相对文件路径，不允许绝对路径、反斜杠或 `..` 路径段。

不同原始文件映射到相同的来源和归档名称时，共享同一版本历史：`latest` 选择最大已提交 ID，`merge` 按现有版本顺序合并。包含/排除规则和 `display` 始终基于原始相对路径；回收操作仍针对原始本地文件，并验证映射名称及指纹。

来源文件或目录统一通过 `sources[].path` 配置。

### 多来源与预览

```yaml
sources:
  - name: logs
    path: /data/log
    display:
      match: '^([^/]+)/'
      group: '$1'
    match:
      include:
        - \.log$
      exclude:
        - (^|/)debug\.log$
    ready:
      minAge: 24h
      minIdle: 1h
    compression: 3
    retention:
      archivedAction: retain
      excludedMaxAge: 0
  - name: backups
    path: /data/backup
    display:
      group: 数据库备份
    match:
      include:
        - \.(sql|dump|gz)$
    compression: 0
    retention:
      archivedAction: retain
```

内部使用 `ArchiveMode` 区分执行规则：

| 模式 | 触发入口 | 年龄条件 |
| --- | --- | --- |
| `on-demand`（`ArchiveModeOnDemand`） | 手动 `push`，含预览 | 跳过 `minAge` 和 `minIdle` |
| `scheduled`（`ArchiveModeScheduled`） | 定时扫描 | 检查 `minAge` 和 `minIdle` |
| `disk-pressure`（`ArchiveModeDiskPressure`） | 磁盘压力扫描 | 检查 `minIdle`，按批次选择文件 |

这些模式由调用入口设置，不新增 CLI 参数，配置位于 `archive.schedule.push`。到期排除文件的回收独立于上传年龄条件。

`ready.minAge` 默认 `1h`，`ready.minIdle` 默认 `24h`；用于自动扫描，手动推送不受年龄条件限制。`compression` 默认 `0`，表示上传原始内容。设置 `1–22` 启用对应等级的 seekable zstd 压缩。清理默认关闭，来源之间互不继承策略。

```bash
strata push --source backups --dry-run
strata push --dry-run /data/backup/daily/orders.sql
strata push --source backups
strata ls --source backups
strata pull --source backups
```

预览在终端中使用通用字段布局（文本隐藏 `size` 字段），标签和值同行对齐，记录之间留空行；长内容按终端宽度换行，新增字段自动显示。管道、重定向或指定 `-o json` 时向 stdout 输出 JSON Lines，诊断日志写入 stderr；包含来源、完整相对路径、展示分组、匹配结果、压缩方式、候选对象键和回收条件。候选对象键使用实际采样指纹生成。预览只读取本地状态和指纹采样，不连接数据库/S3、不压缩上传、不写元数据、不删除文件，因此无需数据库或存储凭证；也不判断远端查重是否命中。预览不是执行承诺，实际执行仍会重新验证源文件和远端对象。

显式路径必须属于已配置来源，`--source` 用于选择来源，不重写来源标识。重复或嵌套的输入路径会合并，避免同一文件被重复处理。

## 按场景配置

以下示例中的来源互相独立，按需要选用。`<指纹>` 由程序生成；所有对象键均以来源名作为第一层目录。

### 目录：使用默认展示与存储规则

```yaml
sources:
  - name: logs
    path: /data/log/crm
    compression: 3
```

文件 `/data/log/crm/crm-123/request/app.log` 的结果：

| 项目 | 结果 |
| --- | --- |
| 原始相对路径 | `crm-123/request/app.log` |
| 展示分组 | `crm-123` |
| 归档名称 | `crm-123/request/app.log` |
| 对象 key | `logs/crm-123/request/<指纹>.app.log.zst` |
| 解压恢复路径 | `<output>/logs/crm-123/request/app.log` |

### 保留来源目录这一层

扫描范围仍为 `/data/log/crm`，但希望远端保留 `crm`：

```yaml
sources:
  - name: logs
    path: /data/log/crm
    store:
      match: '^/data/log/(.*)$'
      group: '${1}'
```

`/data/log/crm/crm-123/request/app.log` 的归档名称变为 `crm/crm-123/request/app.log`，对象 key 为 `logs/crm/crm-123/request/<指纹>.app.log`。未启用压缩，因此没有额外 `.zst`。展示分组仍为 `crm-123`。

### 单文件：自定义展示与存储名称

```yaml
sources:
  - name: audit
    path: /var/log/audit/current.log
    display:
      group: security
    store:
      group: security/audit.log
    compression: 3
```

该文件展示为 `security`，归档名称为 `security/audit.log`，对象 key 为 `audit/security/<指纹>.audit.log.zst`，解压后恢复为 `<output>/audit/security/audit.log`。省略 `display` 与 `store` 时，分组为 `audit`，归档名称为 `current.log`。

### 将轮转日志映射为同一个逻辑文件

```yaml
sources:
  - name: requests
    path: /data/requests
    match:
      include:
        - '^app-[0-9]{4}-[0-9]{2}-[0-9]{2}\.log$'
    store:
      match: '^/data/requests/app-[0-9]{4}-[0-9]{2}-[0-9]{2}\.log$'
      group: app.log
```

`app-2026-11-12.log` 与 `app-2026-11-13.log` 均归入 `app.log`，各自保留指纹与版本。`latest` 只选择匹配范围内已提交 ID 最大的版本；需要拼接内容时显式使用 `merge`：

```bash
strata push --source requests --dry-run -o json
strata push --source requests
strata ls --source requests --file app.log
strata pull --source requests --file app.log --mode merge
```

`merge` 按记录中的文件创建时间与 ID 排序，不按原始文件名日期排序。

## 文件筛选规则

保留 `match` 分组，使用 Go 正则表达式匹配来源内的原始相对路径。路径分隔符为 `/`，单文件来源匹配文件名；`store` 映射不会改变筛选输入。

```yaml
sources:
  - name: logs
    path: /root/test
    match:
      include: []
      exclude: []
```

两个列表为空表示不限制文件名，也可省略整个 `match`。不默认排除 `.zst`：它可能就是需要归档的源文件，且程序不会在来源目录生成压缩产物。

只上传 `.log`、排除调试日志的示例：

```yaml
sources:
  - name: logs
    path: /root/test
    match:
      include:
        - '\.log$'
      exclude:
        - '(^|/)debug\.log$'
```

命中任意排除规则即不上传，排除优先于包含；包含列表非空时，至少命中一条包含规则才上传。这些规则是正则，不支持将 `*.log` 当作 glob 通配符使用。排除文件的本地清理由 `retention.excludedMaxAge` 独立控制，默认 `0` 保留。

`match` 决定文件是否参与归档；`display.match` 提取展示分组；`store.match` 映射归档名称，三者职责独立。

## 来源默认值与显式关闭

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `ready.minAge` | `1h` | 定时扫描要求的最小文件年龄；`0` 关闭此年龄限制 |
| `ready.minIdle` | `24h` | 自动扫描要求的最小未修改时长；`0` 关闭此限制 |
| `compression` | `0` | `0` 上传原始内容，`1–22` 指定 zstd 压缩等级 |
| `retention.archivedAction` | `retain` | 保留本地已归档文件 |
| `retention.excludedMaxAge` | `0` | 保留被排除文件 |

例如，关闭自动扫描的年龄限制，同时启用 zstd：

```yaml
sources:
  - name: logs
    path: /root/test
    ready:
      minAge: 0
      minIdle: 0
    compression: 3
```

显式 `0` 不会被默认值覆盖。手动 `push` 及其预览始终跳过这两个年龄条件。
