using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using PLCCommunication;
using PLCCommunication.LogNet;
using PLCCommunication.MQTT;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;

namespace WindowsService1
{
    public class MqttClientWrapper
    {
        private MqttClient mqttClient;
        public bool mqttIsConnected;
        private readonly MqttTopicLogger _mqttTopicLogger = MqttTopicLogger.Instance;
        private const int MaxReconnectAttempts = 5;
        private const int ReconnectDelay = 5000; // 5 seconds
        private readonly System.Threading.SemaphoreSlim _connectLock = new System.Threading.SemaphoreSlim(1, 1);
        private readonly Dictionary<string, (MessageFormat Format, bool TruncateLongMessage)> _subscriptions = new Dictionary<string, (MessageFormat, bool)>();

        /// <summary>
        /// MQTT连接状态属性
        /// </summary>
        public bool IsConnected => mqttIsConnected;

        private MqttConnectionOptions options;
        public event Action<string, string, string> OnMessageReceived;
        public long ReceiveCount { get; private set; }

        public PLCCommunication.LogNet.ILogNet LogNet = new LogNetDateTime("D:\\APILog\\Logs\\MQTTLogs", GenerateMode.ByEveryDay, 20);

        public enum MessageFormat
        {
            Binary,
            Text,
            Xml,
            Json
        }


        public MqttClientWrapper(string ipAddress, int port, string clientId, MqttCredential credentials)
        {
            InitializeMqttOptions(ipAddress, port, clientId, credentials);
        }

        private void InitializeMqttOptions(string ipAddress, int port, string clientId, MqttCredential credentials)
        {
            options = new MqttConnectionOptions
            {
                IpAddress = ipAddress,
                Port = port,
                ClientId = clientId,
                Credentials = credentials,
                UseRSAProvider = false,
                CleanSession = true,  // 改为 true，避免旧会话冲突
                UseSSL = false,
                SSLSecure = false,
                CertificateFile = "",
                KeepAlivePeriod = TimeSpan.FromSeconds(100.0),
                KeepAliveSendInterval = TimeSpan.FromSeconds(30.0),
                ConnectTimeout = 5,
                WillMessage = null
            };
        }

        public async Task InitializeAndConnectAsync()
        {
            try
            {
                await RecreateAndConnectAsync();
            }
            catch (Exception ex)
            {
                _mqttTopicLogger.WriteSystemError($"MQTT 初始化失败: {ex.Message}", ex);
            }
        }

        private async Task ConnectMqttAsync()
        {
            // 保持向后兼容的名称，实际执行重建+连接
            await RecreateAndConnectAsync();
        }

        private async Task<bool> RecreateAndConnectAsync()
        {
            await _connectLock.WaitAsync();
            try
            {
                try
                {
                    if (mqttClient != null)
                    {
                        await mqttClient.ConnectCloseAsync();
                    }
                }
                catch { }

                mqttClient = new MqttClient(options);
                JYResult connect = await mqttClient.ConnectServerAsync();
                mqttIsConnected = connect.IsSuccess;

                if (!connect.IsSuccess)
                {
                    _mqttTopicLogger.WriteSystemError($"MQTT 无法连接到服务器 {options.IpAddress}:{options.Port}, ClientId: {options.ClientId}, 错误: {connect.Message ?? "未知错误"}");
                    return false;
                }

                // 连接成功后重订阅所有主题
                ResubscribeAll();
                return true;
            }
            catch (Exception ex)
            {
                mqttIsConnected = false;
                _mqttTopicLogger.WriteSystemError($"MQTT 连接到服务器 {options.IpAddress}:{options.Port} 时发生异常, ClientId: {options.ClientId}, 错误: {ex.Message}", ex);
                return false;
            }
            finally
            {
                _connectLock.Release();
            }
        }

        public async Task<bool> EnsureConnectedAsync()
        {
            if (mqttClient != null && mqttClient.IsConnected)
            {
                mqttIsConnected = true;
                return true;
            }
            return await RecreateAndConnectAsync();
        }


        public async Task SendMessageAsync(string source, string publishTopic, string type, JObject messageObj)
        {
            if (!await EnsureConnectedAsync())
            {
                throw new InvalidOperationException("无法与 MQTT 代理建立连接.");
            }
            try
            {
                if (messageObj != null)
                {
                    string json = messageObj.ToString();
                    //string json = JsonConvert.SerializeObject(messageObj);
                    JYResult result = await mqttClient.PublishMessageAsync(new MqttApplicationMessage
                    {
                        Topic = publishTopic,
                        QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce,
                        Payload = Encoding.UTF8.GetBytes(json),
                        Retain = false,
                    });
                    if (!result.IsSuccess)
                    {
                        _mqttTopicLogger.WriteTopicLog(publishTopic, $"线程 [{source}] 发送 [{type}] 消息失败: {result.Message}", "ERROR");
                    }
                }
            }
            catch (ObjectDisposedException ex)
            {
                _mqttTopicLogger.WriteSystemError($"发送消息时发现已释放的 Socket，对象将重建并重试一次: {ex.Message}", ex);
                if (await ReconnectWithRetry())
                {
                    await SendMessageAsync(source, publishTopic, type, messageObj);
                }
            }
            catch (System.Net.Sockets.SocketException ex)
            {
                _mqttTopicLogger.WriteSystemError($"发送消息时 Socket 异常，准备重连并重试一次: {ex.Message}", ex);
                if (await ReconnectWithRetry())
                {
                    await SendMessageAsync(source, publishTopic, type, messageObj);
                }
            }
            catch (Exception ex)
            {
                // 兜底：若异常包含已释放提示，同样尝试一次重连后重试
                if (ex.Message?.IndexOf("已释放", StringComparison.OrdinalIgnoreCase) >= 0 ||
                    ex.Message?.IndexOf("disposed", StringComparison.OrdinalIgnoreCase) >= 0)
                {
                    _mqttTopicLogger.WriteSystemError($"发送消息出现已释放对象提示，准备重连并重试一次: {ex.Message}", ex);
                    if (await ReconnectWithRetry())
                    {
                        await SendMessageAsync(source, publishTopic, type, messageObj);
                        return;
                    }
                }
                _mqttTopicLogger.WriteSystemError($"发送消息错误: {ex.Message}", ex);
            }
        }


        public async Task SendMessageAsync(string source, string publishTopic, string type, string messageObj)
        {
            if (!await EnsureConnectedAsync())
            {
                throw new InvalidOperationException("无法与 MQTT 代理建立连接.");
            }
            try
            {
                if (messageObj != null)
                {
                    //string json = JsonConvert.SerializeObject(messageObj);
                    //if(source)
                    //{

                    //}
                  
                    JYResult result = await mqttClient.PublishMessageAsync(new MqttApplicationMessage
                    {
                        Topic = publishTopic,
                        QualityOfServiceLevel = MqttQualityOfServiceLevel.AtMostOnce,
                        Payload = Encoding.UTF8.GetBytes(messageObj),
                        Retain = false,
                    });

                    if (!result.IsSuccess)
                    {
                        _mqttTopicLogger.WriteTopicLog(publishTopic, $"线程 [{source}] 发送 [{type}] 消息失败: {result.Message}", "ERROR");
                    }
                }
            }
            catch (ObjectDisposedException ex)
            {
                _mqttTopicLogger.WriteSystemError($"发送消息时发现已释放的 Socket，对象将重建并重试一次: {ex.Message}", ex);
                if (await ReconnectWithRetry())
                {
                    await SendMessageAsync(source, publishTopic, type, messageObj);
                }
            }
            catch (System.Net.Sockets.SocketException ex)
            {
                _mqttTopicLogger.WriteSystemError($"发送消息时 Socket 异常，准备重连并重试一次: {ex.Message}", ex);
                if (await ReconnectWithRetry())
                {
                    await SendMessageAsync(source, publishTopic, type, messageObj);
                }
            }
            catch (Exception ex)
            {
                if (ex.Message?.IndexOf("已释放", StringComparison.OrdinalIgnoreCase) >= 0 ||
                    ex.Message?.IndexOf("disposed", StringComparison.OrdinalIgnoreCase) >= 0)
                {
                    _mqttTopicLogger.WriteSystemError($"发送消息出现已释放对象提示，准备重连并重试一次: {ex.Message}", ex);
                    if (await ReconnectWithRetry())
                    {
                        await SendMessageAsync(source, publishTopic, type, messageObj);
                        return;
                    }
                }
                _mqttTopicLogger.WriteSystemError($"发送消息错误: {ex.Message}", ex);
            }
        }



        public void SubscribeMessage(string topic, MessageFormat format = MessageFormat.Text, bool truncateLongMessage = false)
        {
            // 记录订阅，便于断线重连后恢复
            if (!_subscriptions.ContainsKey(topic))
            {
                _subscriptions[topic] = (format, truncateLongMessage);
            }

            if (!mqttIsConnected)
            {
                EnsureConnectedAsync().GetAwaiter().GetResult();
            }

            try
            {
                JYResult operateResult = mqttClient.SubscribeMessage(new string[] { topic });
                if (!operateResult.IsSuccess)
                {
                    _mqttTopicLogger.WriteTopicLog(topic, $"订阅消息失败: {operateResult.Message}", "ERROR");
                    return;
                }

                SubscribeTopic subscribeTopic = mqttClient.GetSubscribeTopic(topic);
                if (subscribeTopic != null)
                {
                    subscribeTopic.OnMqttMessageReceived += (sender, args) =>
                    {
                        HandleReceivedMessage(args.Topic, args.Payload, format, truncateLongMessage);
                    };
                    
                    // 订阅成功，记录到 LogMqtt 文件夹
                    _mqttTopicLogger.WriteMessageReceived(topic, "[订阅成功]", "MqttClientWrapper");
                }
                else
                {
                    _mqttTopicLogger.WriteTopicLog(topic, "无法获取订阅主题", "ERROR");
                }
            }
            catch (Exception ex)
            {
                _mqttTopicLogger.WriteTopicLog(topic, $"订阅主题时出错: {ex.Message}", "ERROR");
            }
        }

        private void HandleReceivedMessage(string topic, byte[] payload, MessageFormat format, bool truncateLongMessage)
        {
            ReceiveCount++;
            string text = string.Empty;

            try
            {
                switch (format)
                {
                    case MessageFormat.Binary:
                        text = BitConverter.ToString(payload).Replace("-", " ");
                        break;
                    case MessageFormat.Text:
                        text = Encoding.UTF8.GetString(payload);
                        break;
                    case MessageFormat.Xml:
                        try
                        {
                            text = XElement.Parse(Encoding.UTF8.GetString(payload)).ToString();
                        }
                        catch
                        {
                            text = Encoding.UTF8.GetString(payload);
                        }
                        break;
                    case MessageFormat.Json:
                        try
                        {
                            text = JObject.Parse(Encoding.UTF8.GetString(payload)).ToString();
                        }
                        catch
                        {
                            text = Encoding.UTF8.GetString(payload);
                        }
                        break;
                }
             

                string timestamp = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss.fff");
                OnMessageReceived?.Invoke(timestamp, topic, text);
            }
            catch (Exception ex)
            {
                _mqttTopicLogger.WriteTopicLog(topic, $"处理收到的消息时出错: {ex.Message}", "ERROR");
            }
        }

        public void UnsubscribeMessage(string topic)
        {
            try
            {
                JYResult operateResult = mqttClient.UnSubscribeMessage(new string[] { topic });
                if (!operateResult.IsSuccess)
                {
                    _mqttTopicLogger.WriteTopicLog(topic, $"取消订阅主题失败: {operateResult.Message}", "ERROR");
                }
            }
            catch (Exception ex)
            {
                _mqttTopicLogger.WriteTopicLog(topic, $"取消订阅主题时出错: {ex.Message}", "ERROR");
            }
        }



        // 采用指数退避算法
        private async Task<bool> ReconnectWithRetry()
        {
            int attempt = 0;
            TimeSpan delay = TimeSpan.FromSeconds(5);

            while (attempt < MaxReconnectAttempts)
            {
                try
                {
                    bool ok = await RecreateAndConnectAsync();
                    if (ok) return true;
                }
                catch (Exception ex)
                {
                    _mqttTopicLogger.WriteSystemError($"第{attempt}次重连失败: {ex.Message}", ex);
                }

                await Task.Delay(delay);
                delay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 60)); // 上限60秒
                attempt++;
            }
            return false;
        }

       

    

        public async Task Disconnect()
        {
            try
            {
                if (mqttClient != null)
                {
                    await mqttClient.ConnectCloseAsync();
                }
            }
            catch { }
            finally
            {
                mqttIsConnected = false;
                mqttClient = null;
            }
        }

        private void ResubscribeAll()
        {
            try
            {
                foreach (var kv in _subscriptions)
                {
                    try
                    {
                        // 再次调用 SubscribeMessage，确保事件绑定与库内部订阅都恢复
                        SubscribeMessage(kv.Key, kv.Value.Format, kv.Value.TruncateLongMessage);
                    }
                    catch (Exception ex)
                    {
                        _mqttTopicLogger.WriteTopicLog(kv.Key, $"重连后重订阅失败: {ex.Message}", "ERROR");
                    }
                }
            }
            catch (Exception ex)
            {
                _mqttTopicLogger.WriteSystemError($"恢复订阅时出错: {ex.Message}", ex);
            }
        }
    }
}
