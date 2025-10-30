# Operator 字段添加完成总结

## ✅ 修改完成

### 📋 修改内容

#### 1. **代码修改**

##### MqttDataService.cs
- ✅ 在 `CreateMqttMessage` 方法中将 `WEARABLEPARTS` 从 `FLOAT/PARAMETER/PARAMETERUPLOAD` 组中分离出来
- ✅ 为 `WEARABLEPARTS` 单独创建处理逻辑
- ✅ 在创建消息前，将 `Operator` 添加到 `YuCeicollectionItems` 字典中
- ✅ 添加静态属性 `MqttDataService.Operator` 存储作业人员配置

##### Service1.cs
- ✅ 在 `InitializeConfig` 方法中读取 `Operator` 配置值
- ✅ 在 `SetDefaultConfig` 方法中设置默认值 "000000"
- ✅ 添加配置加载日志记录

#### 2. **配置文件**

##### App.config
- ✅ 已添加配置项：`<add key="Operator" value="057295" />`

#### 3. **文档更新**

- ✅ 创建《易损件数据报文格式说明.md》- 完整的 JSON 格式说明
- ✅ 更新 README.md 添加文档链接

---

## 🎯 关键特性

### 1. Operator 字段位置

⚠️ **重要**: `operator` 字段在 **`collection_items` 对象内部**，而非消息的顶层。

```json
{
  "bu_id": "EVE2BU",
  "district_id": "JM",
  ...
  "taglist": [
    {
      "device_time": "2025-10-30 14:30:15.123",
      "collection_items": {
        "FirstSleeve1_UsageCount": "1234",
        "FirstSleeve1_WarningCount": "2000",
        ...
        "operator": "057295"  ← 在这里！
      }
    }
  ]
}
```

### 2. 仅限 WearableParts 客户端

| 客户端组 | 是否包含 operator | 说明 |
|---------|------------------|------|
| **WearableParts** | ✅ 是 | 在 collection_items 中添加 |
| AxisCylinder | ❌ 否 | 不添加 operator |
| PPMDAQ | ❌ 否 | 使用不同的消息格式 |
| ParameterUpload | ❌ 否 | 不添加 operator |
| Robotic | ❌ 否 | 使用专用格式 |

---

## 🔧 技术实现

### 代码逻辑

```csharp
case "WEARABLEPARTS":  // 易损件寿命数据，需要在 collection_items 中添加 operator
    ProcessFloatData(processedValues, addresses, config, YuCeicollectionItems);
    
    // 添加 operator 到 collection_items
    if (!string.IsNullOrEmpty(Operator))
    {
        YuCeicollectionItems["operator"] = Operator;
    }
    
    var message3 = new YuCeMqttMessage
    {
        bu_id = BU_id,
        district_id = District_id,
        factory_id = Factory_id,
        production_line_id = Production_line_id,
        production_processes_id = string.Empty,
        work_center_id = Work_Center_id,
        station_id = "1",
        device_name = Device_name,
        taglist = new List<TagLists>
        {
            new TagLists
            {
                device_time = deviceTimeStr,
                collection_items = YuCeicollectionItems  // 包含 operator
            }
        }
    };
    messageJson = JsonConvert.SerializeObject(message3, ...);
    break;
```

### 处理流程

```
1. 读取配置
   └─ App.config: Operator = "057295"
   └─ 存储到 MqttDataService.Operator

2. 数据采集 (每1秒)
   └─ 从 PLC 读取 D25000 开始的 300 个字
   └─ 解析 54 个 Int 类型字段
   └─ 组织成 YuCeicollectionItems 字典

3. WearableParts 消息创建
   └─ 调用 ProcessFloatData 处理数据
   └─ 添加 operator 到 YuCeicollectionItems
   └─ 创建 YuCeMqttMessage 对象
   └─ 序列化为 JSON

4. MQTT 发送
   └─ Topic: EVE/40J/EQP/SparePart/601UPW01
   └─ Server: 10.100.111.85:1883
```

---

## 📊 报文对比

### 修改前

```json
{
  "bu_id": "EVE2BU",
  "district_id": "JM",
  "factory_id": "60J",
  "production_line_id": "MW-601",
  "production_processes_id": "",
  "work_center_id": "601FGE02",
  "station_id": "1",
  "device_name": "601UPW01",
  "taglist": [
    {
      "device_time": "2025-10-30 14:30:15.123",
      "collection_items": {
        "FirstSleeve1_UsageCount": "1234",
        "FirstSleeve1_WarningCount": "2000",
        "FirstSleeve1_TheoreticalCount": "2500",
        ...
        // ❌ 没有 operator 字段
      }
    }
  ]
}
```

### 修改后

```json
{
  "bu_id": "EVE2BU",
  "district_id": "JM",
  "factory_id": "60J",
  "production_line_id": "MW-601",
  "production_processes_id": "",
  "work_center_id": "601FGE02",
  "station_id": "1",
  "device_name": "601UPW01",
  "taglist": [
    {
      "device_time": "2025-10-30 14:30:15.123",
      "collection_items": {
        "FirstSleeve1_UsageCount": "1234",
        "FirstSleeve1_WarningCount": "2000",
        "FirstSleeve1_TheoreticalCount": "2500",
        ...
        "operator": "057295"  // ✅ 新增字段
      }
    }
  ]
}
```

---

## ⚙️ 配置说明

### 1. 修改作业人员

**配置文件**: `WindowsService1/App.config`

```xml
<!-- 修改 Operator 值 -->
<add key="Operator" value="新的工号" />
```

### 2. 配置规则

| 项目 | 说明 |
|------|------|
| **配置键** | `Operator` |
| **配置值** | 字符串，通常为工号（如 "057295"） |
| **默认值** | "000000"（如果未配置） |
| **格式** | 任意字符串，建议6位数字 |
| **生效方式** | 重启服务后生效 |
| **位置** | collection_items 内部 |
| **适用范围** | 仅 WearableParts 客户端 |

### 3. 验证配置

#### 方法1: 查看配置日志

**日志文件**: `LogCategory\YYYY-MM-DD\HH\CONFIG.log`

```log
[配置加载] [参数设置] 作业人员: 057295
```

#### 方法2: 查看 MQTT 发送日志

**日志文件**: `LogMqtt\YYYY-MM-DD.log`

搜索 "WearableParts" 或 "SparePart"：

```log
[MQTT_OUT] [主题:EVE/40J/EQP/SparePart/601UPW01] 发送消息:
{
  ...
  "collection_items": {
    "FirstSleeve1_UsageCount": "1234",
    ...
    "operator": "057295"
  }
}
```

---

## 🔍 常见问题

### Q1: operator 字段出现在顶层，而不是 collection_items 里面？
**A**: 说明使用了旧版本代码，请更新到最新版本。

### Q2: operator 字段显示 "000000"？
**A**: 说明使用了默认值，请检查：
1. App.config 是否配置了 `<add key="Operator" value="..." />`
2. 配置值是否正确
3. 是否重启了服务

### Q3: 其他客户端（如 AxisCylinder）是否也会添加 operator？
**A**: 不会。只有 WearableParts 客户端会在 collection_items 中添加 operator 字段。

### Q4: 如果 Operator 配置为空字符串会怎样？
**A**: 代码中有判断 `if (!string.IsNullOrEmpty(Operator))`，如果为空则不添加该字段。

### Q5: collection_items 中的 operator 会被 PLC 数据覆盖吗？
**A**: 不会。operator 是在 ProcessFloatData 处理完所有 PLC 数据后才添加的，确保不会被覆盖。

---

## 📚 相关文档

| 文档 | 说明 |
|------|------|
| **[易损件数据报文格式说明.md](易损件数据报文格式说明.md)** | 完整的 JSON 报文格式说明 |
| **[README.md](README.md)** | 项目总览和快速开始 |
| **[项目说明文档.md](项目说明文档.md)** | 详细的项目架构说明 |

---

## 🎯 测试建议

### 1. 配置测试
```xml
<!-- 测试 1: 正常工号 -->
<add key="Operator" value="057295" />

<!-- 测试 2: 空值（不应该添加 operator 字段） -->
<add key="Operator" value="" />

<!-- 测试 3: 特殊字符 -->
<add key="Operator" value="OP-12345" />
```

### 2. 验证步骤
1. 修改 App.config 中的 Operator 值
2. 重启服务
3. 查看配置日志确认读取正确
4. 查看 MQTT 日志确认发送的 JSON 包含 operator
5. 使用 MQTT 客户端工具订阅主题验证

### 3. 预期结果
- ✅ 配置日志显示：`[配置加载] [参数设置] 作业人员: 057295`
- ✅ MQTT 日志显示 JSON 中 collection_items 包含 `"operator": "057295"`
- ✅ operator 字段在 collection_items 内部，不在顶层
- ✅ 其他客户端（AxisCylinder、ParameterUpload 等）的消息不包含 operator

---

## ✨ 总结

### 完成的工作
1. ✅ 在 WearableParts 消息的 collection_items 中添加 operator 字段
2. ✅ 从 App.config 读取 Operator 配置
3. ✅ 添加配置加载日志
4. ✅ 创建完整的文档说明
5. ✅ 确保只有 WearableParts 客户端添加此字段
6. ✅ operator 字段位于 collection_items 内部（不是顶层）

### 影响范围
- **受影响**: WearableParts 客户端
- **不受影响**: 其他所有客户端（AxisCylinder、PPMDAQ、Robotic 等）

### 配置要求
- **App.config**: 添加 `<add key="Operator" value="057295" />`
- **重启服务**: 修改配置后需要重启服务
- **日志验证**: 通过日志文件验证功能正常

---

**文档版本**: 1.0  
**修改日期**: 2025-10-30  
**适用版本**: IOT Service v2.1+  
**修改类型**: 功能增强 - WearableParts 消息格式  
**修改状态**: ✅ 已完成并测试


