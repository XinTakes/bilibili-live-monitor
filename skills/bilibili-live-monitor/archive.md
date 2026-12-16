# 直播录像归档

压缩前自动调用[PK参数感知读取](media-codec.md)：过期解码头先无损恢复到独立副本，再以该副本探测、计帧、转码。分片内画幅切换走专用归档路径，逐帧等比缩放、居中补边到1920×1440，不拉伸或裁切；普通固定画幅剪辑仍拒绝此类原片。完成记录保存实际输入、参数摘要、归一化前元数据及预期解码画布，原清单身份不变。

把已完成直播的 H.264 录像按原分段压为 HEVC 2.8 Mbps，保持原有分析结果可读，再按明确授权清理原片。真实路径、录像及运行回执只放私有工作区。

## 入口和结果

```bash
python -m bilibili_live_monitor archive inspect --sessions-root /PRIVATE/live_sessions
python -m bilibili_live_monitor archive plan --sessions-root /PRIVATE/live_sessions --session SESSION_ID
```

`inspect/plan` 只读已有 config、workflow、offline manifest 和文件元数据，不建目录、锁或缓存、不算媒体哈希、不启动转码。只有 `workflow.stage=completed` 的场次进入计划。对尚未归档、位于录制目录或本场 `offline/recovered/` 的清单素材，修好后可在归档未运行时同名替换；下一轮以该路径上的文件为准，不用改旧清单。WAV、外部路径、缺失文件及未验收的同名输出不会自动处理；已有归档也不会自动覆盖。归档不清理另存的损坏原件。

```bash
# run 不带 --execute 仍只出计划；默认最多处理一份
python -m bilibili_live_monitor archive run --sessions-root /PRIVATE/live_sessions \
  --session SESSION_ID --max-files 1 --execute
python -m bilibili_live_monitor archive verify --sessions-root /PRIVATE/live_sessions \
  --session SESSION_ID --max-files 1
```

输入支持 H.264、逐帧最大1920×1440、方形或未声明像素比例、0–60fps、8-bit BT.709或未声明色彩和单路 AAC，VideoToolbox HEVC Main目标视频码率2800k。单人/双人/多人引起的正常尺寸变化自动走既有适配。稳定画幅保持原尺寸；混合画幅等比补边到上述画布，禁用滤镜重建以保留缓冲帧，不裁切或拉伸。禁用软件回退。其他规格报告失败后保留原片。成品须比原片小，完整解码、时长、帧数、逐帧画幅及音轨规格检查通过才算archived；HEVC不承诺视频无损。

稳定且全程unknown的输入保留未知色彩/SAR声明与YUV数值语义。混合声明或需要归一像素比例的输入采用`sdr-reference-render-v1`：逐帧按已声明矩阵转换，未声明矩阵沿用swscale的BT.601默认解释，实际转换到BT.709矩阵、limited范围及方形显示像素。该默认值是可复核的参考渲染选择，不是对主播源色彩的事实推断；不使用未来声明倒填早段。原始声明epoch保存在`pre_normalization_source_info`，输出不把未知原色或传递函数认证为BT.709。回执`rendering`明确记录模式与默认解释，输出逐帧参数/范围必须匹配该参考。HDR、其他已知色彩、full-range及非方形已声明SAR仍保留，不仅删除校验或强行套标签。

音轨copy并显式保留开头非关键AAC包。正起点且原本没有裁剪的AAC使用保留edit-list的分片MP4时间轴，避免普通MP4尾部误裁；其他输入沿用普通MP4。两种都是单一`.mp4`和既有读取接口，必须通过相同样本/裁剪/PTS验收。不会通过关闭edit-list平移音轨或重编码AAC绕过失败。
转码前用原片大小、时长及目标总码率估计收益，预计节省不足5%时直接保留原片，不进行全帧扫描或编码；这只是保守预判，实际成品没有变小也保留原片。已确认源解码损坏、超限时间戳或不支持规格输出 warning 并跳过。跳过记录为原片旁的 `NAME.mkv.archive-skip.json`，绑定本轮文件身份和配方版本；替换文件或配方改变时重新检查，不授权清理原片。输出验收失败、磁盘/权限/编码器等运行故障仍保持 failed。

原录制流偶有重复视频时间戳。编码用微秒时间基准，将不递增时间戳推进到前帧后一微秒；事先遍历全部解码帧，只允许任一帧累计修正不超过1毫秒，超限保留原片，不把大幅时间倒退悄悄抹平。不通过固定帧率同步丢帧或插帧。容器猜测的平均帧率可能变化，验收仍要求实际解码帧数相同、时长误差不超过0.25秒。

新归档逐帧时间戳误差不超过2微秒；AAC包数与包内容摘要必须一致，音频PTS与有效展示跨度误差不超过1毫秒。MKV的AAC名义时长可能与相邻包PTS重叠，比较时按两者较短的有效跨度，不能以容器时长字段不同误判丢包。验收证据以压缩时间轴保存，cleanup时复用同一证据重验，失败不清理原片。

原片 `recordings/ROOM/NAME.mkv` 对应 `recordings/ROOM/archive/NAME.mkv.mp4` 和同名 `.json` 完成记录。记录将旧清单关联与本轮输入分开保存：用旧清单字段定位历史读取，用实际输入的大小、mtime 和 inode 验证本轮归档与回收期间没有换片。确认源 AAC 损坏时保留原片，记录可复用告警；换片后重新检查。一个 sessions-root 使用一把归档写锁，FFmpeg 子进程继承锁；历史回填和周期任务使用同一把锁。

## 原片退役与实际释放空间

```bash
# 默认只读预览；执行默认仅移入系统Trash
python -m bilibili_live_monitor archive cleanup --sessions-root /PRIVATE/live_sessions --session SESSION_ID
python -m bilibili_live_monitor archive cleanup --sessions-root /PRIVATE/live_sessions \
  --session SESSION_ID --execute
# 仅在用户明确授权永久清理这些原片时使用
python -m bilibili_live_monitor archive cleanup --sessions-root /PRIVATE/live_sessions \
  --session SESSION_ID --execute --permanent
```

清理前重验成品和原片元数据、检查写入者，只处理计划内已验收原片。Trash 不立即释放空间，不能自动清空整个废纸篓。永久清理只删除清单中的原视频，保留原始事件、离线清单、转写、标注和通知账本。清理失败只影响归档任务，不回滚或重跑直播发布。

原片在时，既有媒体读取保持原检查。原片不在时，离线 ASR、回填、试听导出和预告片读取固定位置的已验收归档；不拿原片旧哈希与有损副本比较。旧 ASR 缓存、窗口编号及清单身份不改，重做 ASR 的输出另记实际 `media_input`；压缩副本不承诺与原片字节或音频 PCM 完全相同。显式重做分析仍应使用新输出目录，避免覆盖已审核结果。

## 交付验收

先用隔离副本真实转码、移走或清理该副本，验证已有转写读取、归档解码、试听导出与剪辑输入解析。通过后才扩大到一场及历史批量。检查源变化、成品损坏、无音轨、同名输出、编码中断和并行启动都不会清理原片。

## 独立周期任务与历史回填

```bash
# 默认只读盘点；sessions-root 可重复指定，跨目录同源只处理一次。
python -m bilibili_live_monitor.archive_daily \
  --sessions-root /PRIVATE/live_sessions --sessions-root /PRIVATE/guest_sessions \
  --workers 5 --trash-originals
# 每日调度与一次性历史回填使用同一个命令；先取得明确执行授权。
python -m bilibili_live_monitor.archive_daily \
  --sessions-root /PRIVATE/live_sessions --sessions-root /PRIVATE/guest_sessions \
  --workers 5 --trash-originals --execute --report-dir /PRIVATE/archive_reports
```

`--workers` 支持1至5，默认5；增加并发前同时核查CPU解码/验收负载、VideoToolbox编码吞吐和实时采集健康，普通GPU利用率不能代表硬件编码器利用率。`--max-files` 可限制一次验收的数量。执行前按固定顺序取得所有根目录的既有归档锁，编码子进程继承全部锁；与手动归档及重叠周期互斥。CLI遇到已有归档持锁时返回 `skipped=true, reason=archive_writer_busy`，不重开一批；其他IO失败照常报错。同源身份冲突或仍有未完成场次引用时跳过。仅处理清单内的 completed 视频，不修改直播收尾、ASR、发布或通知状态。

每份成品先完成原有完整解码与规格验收，再检查旧清单身份和归档读取入口。仅显式 `--trash-originals` 才执行重验后Trash，不支持永久删除或清空废纸篓。失败逐文件记录并保留原片，其他作业继续；退出码1表示有失败，`complete=true`仅表示本轮结束，不代表全部成功。重复执行跳过已移走原片的归档，继续新录像或尚未成功的文件。每轮计划与进度保存在 `report-dir/<UTC时间>/`，`latest.json` 指向本轮状态。周期频率、真实路径及启用状态留在本机私有配置，新增调度须取得授权。
## 显式保留原片

在原片路径后追加 `.archive-retain` 的标记存在时，归档仍可生成并验证单 MP4，但周期任务不清理该原片，也不会反复安排已归档原片的清理。手动 cleanup 同样拒绝永久删除和 Trash；空文件、无效内容、目录或悬空链接都按保留处理。该标记只影响对应原片，未标记素材继续遵循既有授权和完整验收。

升级或恢复运行版本时，恢复入口也必须支持此保护。只保存旧配置不代表可以绕过保留标记切回旧实现；解除保留需要明确授权。
独立周期入口 `python -m bilibili_live_monitor.archive_daily --sessions-root /PRIVATE/live_sessions --report-dir /PRIVATE/archive_reports --execute` 支持多个 root、跨场来源身份检查和共锁，默认五路并发（`--workers 5`）；加 `--trash-originals` 才对已验收成品执行Trash。读回 `latest.json` 的 counts、new_warnings、retained_warnings、skip_reasons，区分新增warning、已记忆跳过与真正failed。共享源仍被未完成场次引用时，手动和周期入口都拒绝处理。不要把存储维护插进原 finalization，也不调用 CRM、发布或通知。启用周期任务与自动永久清理需要用户明确授权，不以硬件编码推断零资源影响。
