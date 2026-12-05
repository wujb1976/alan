import argparse
import os
import re
import socket
import ssl
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

# 禁用SSL警告
ssl._create_default_https_context = ssl._create_unverified_context

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_TEMPLATE_FILE = os.path.join(SCRIPT_DIR, "dome.txt")
DEFAULT_OUTPUT_DIR = SCRIPT_DIR
DEFAULT_SOURCE_URLS = [
    "https://raw.githubusercontent.com/best-fan/iptv-sources/refs/heads/main/cn_all.m3u8",
]
DEFAULT_EPG_URL = (
    "https://gh-proxy.com/https://raw.githubusercontent.com/adminouyang/231006/"
    "refs/heads/main/py/TV/EPG/epg.xml"
)

# ====================== 配置类 ======================
class SpeedTestConfig:
    """测速配置类"""
    # 测速阈值
    SPEED_THRESHOLD = 600  # KB/s
    CHECK_TIMEOUT = 5
    MAX_WORKERS = 30
    
    # 深度测速参数
    DEEP_TEST_SIZE = 1024 * 1024  # 1MB
    CHUNK_SIZE = 64 * 1024  # 64KB
    MAX_DEEP_TIME = 1.2
    
    # 重试策略
    MAX_RETRIES = 2
    RETRY_DELAY = 0.5
    
    # 头信息
    HEADERS = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3',
        'Accept': '*/*',
        'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
        'Connection': 'keep-alive',
        'Cache-Control': 'no-cache',
    }


# ====================== 测速引擎 ======================
class SpeedTestEngine:
    """测速引擎类"""
    
    def __init__(self, config):
        self.config = config
        self.speed_results = {}  # 主频道 -> 列表[(URL, 速度)]
        self.failed_urls = set()
        self.cache = {}
        self.cache_ttl = 300
        self._lock = threading.RLock()
        self.stats = {
            'total_tested': 0,
            'passed': 0,
            'failed': 0,
            'retried': 0,
            'cached': 0,
            'avg_speed': 0,
            'max_speed': 0,
            'min_speed': float('inf'),
            'speed_samples': []
        }
        
    def _clean_url(self, url):
        """清理URL参数，用于去重"""
        try:
            parsed = urlparse(url)
            return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
        except:
            return url
            
    def _is_cached(self, url, group_name):
        """检查是否有缓存结果"""
        cache_key = f"{self._clean_url(url)}_{group_name}"
        with self._lock:
            if cache_key in self.cache:
                result, timestamp = self.cache[cache_key]
                if time.time() - timestamp < self.cache_ttl:
                    return result
        return None
    
    def _set_cache(self, url, group_name, result):
        """设置缓存"""
        cache_key = f"{self._clean_url(url)}_{group_name}"
        with self._lock:
            self.cache[cache_key] = (result, time.time())
        
    def _check_url_safety(self, url):
        """URL安全检查"""
        try:
            parsed = urlparse(url)
            if not parsed.scheme in ('http', 'https'):
                return False, "不支持的协议"
            if not parsed.netloc:
                return False, "无效的域名"
            if ' ' in url:
                return False, "URL包含空格"
            return True, "OK"
        except Exception as e:
            return False, f"URL解析失败: {str(e)[:30]}"
            
    def _get_speed_with_retry(self, url, group_name, channel_name, retry_count=0):
        """带重试的测速函数 - 增加channel_name参数"""
        with self._lock:
            if url in self.failed_urls and retry_count == 0:
                return 0.0
            
        cached_result = self._is_cached(url, group_name)
        if cached_result is not None:
            with self._lock:
                self.stats['cached'] += 1
            return cached_result
            
        is_deep = True  # 所有频道都进行深度测速
        start_time = time.time()
        
        try:
            is_safe, reason = self._check_url_safety(url)
            if not is_safe:
                return 0.0
                
            req = urllib.request.Request(url, headers=self.config.HEADERS)
            response = urllib.request.urlopen(req, timeout=self.config.CHECK_TIMEOUT)
            
            ttfb = time.time() - start_time
            
            if ttfb > 3:
                response.close()
                return 0.0
                
            result = self._deep_speed_test(url, response, ttfb, channel_name)
            
            if result > 0:
                self._set_cache(url, group_name, result)
                
            return result
            
        except urllib.error.HTTPError as e:
            if e.code in [403, 404, 500, 502, 503]:
                with self._lock:
                    self.failed_urls.add(url)
                return 0.0
            elif retry_count < self.config.MAX_RETRIES:
                time.sleep(self.config.RETRY_DELAY * (retry_count + 1))
                with self._lock:
                    self.stats['retried'] += 1
                return self._get_speed_with_retry(url, group_name, channel_name, retry_count + 1)
            else:
                return 0.0
                
        except (urllib.error.URLError, socket.timeout):
            if retry_count < self.config.MAX_RETRIES:
                time.sleep(self.config.RETRY_DELAY * (retry_count + 1))
                with self._lock:
                    self.stats['retried'] += 1
                return self._get_speed_with_retry(url, group_name, channel_name, retry_count + 1)
            else:
                with self._lock:
                    self.failed_urls.add(url)
                return 0.0
                
        except Exception as e:
            return 0.0
                
    def _deep_speed_test(self, url, response, ttfb, channel_name):
        """深度测速实现 - 增加channel_name参数"""
        downloaded = 0
        speed_samples = []
        test_start = time.time()
        
        try:
            while downloaded < self.config.DEEP_TEST_SIZE:
                chunk_start = time.time()
                chunk = response.read(min(self.config.CHUNK_SIZE, 
                                        self.config.DEEP_TEST_SIZE - downloaded))
                if not chunk:
                    break
                    
                chunk_time = time.time() - chunk_start
                if chunk_time > 0:
                    chunk_speed = len(chunk) / chunk_time / 1024
                    speed_samples.append(chunk_speed)
                
                downloaded += len(chunk)
                
                if time.time() - test_start > self.config.MAX_DEEP_TIME:
                    break
                    
            response.close()
            
            if not speed_samples or downloaded == 0:
                return 0.0
                
            if len(speed_samples) >= 5:
                median_speed = statistics.median(speed_samples)
                if median_speed > 0:
                    filtered_speeds = [s for s in speed_samples if 0.5 <= s / median_speed <= 2.0]
                else:
                    filtered_speeds = []
                if filtered_speeds:
                    avg_speed = sum(filtered_speeds) / len(filtered_speeds)
                else:
                    avg_speed = median_speed
            else:
                avg_speed = sum(speed_samples) / len(speed_samples)
                
            if len(speed_samples) > 1:
                try:
                    speed_std = statistics.stdev(speed_samples) if len(speed_samples) >= 2 else 0
                    stability = 1.0 - min(speed_std / avg_speed, 1.0) if avg_speed > 0 else 0
                except:
                    stability = 1.0
            else:
                stability = 1.0
                
            final_speed = avg_speed * (0.7 + 0.3 * stability)
            
            with self._lock:
                self.stats['max_speed'] = max(self.stats['max_speed'], final_speed)
                self.stats['min_speed'] = min(self.stats['min_speed'], final_speed)
                self.stats['speed_samples'].append(final_speed)
            
            ttfb_ms = ttfb * 1000
            
            # 修改这里的打印输出，增加频道名和链接
            # 截断频道名和链接，避免输出过长
            channel_display = channel_name[:20] if len(channel_name) > 20 else channel_name
            url_display = url[:60] if len(url) > 60 else url
            
            with self._lock:
                print(f"  ✓ 频道: {channel_display:<20} | 链接: {url_display:<60} | "
                      f"下载: {downloaded/1024:6.1f}KB | 速度: {final_speed:7.1f}KB/s | "
                      f"TTFB: {ttfb_ms:5.1f}ms")
                  
            return final_speed
            
        except Exception as e:
            try:
                response.close()
            except:
                pass
            return 0.0
        
    def get_stats(self):
        """获取统计信息"""
        if self.stats['speed_samples']:
            self.stats['avg_speed'] = sum(self.stats['speed_samples']) / len(self.stats['speed_samples'])
        return self.stats



# ====================== 频道模板处理 ======================
class ChannelTemplate:
    """频道模板处理类"""
    
    def __init__(self, template_file):
        self.template_file = template_file
        self.categories = []  # 保存分类顺序
        self.channel_map = {}  # 别名到主频道名的映射
        self.main_channels = {}  # 主频道到分类的映射
        self.category_channels = {}  # 分类下的主频道列表（按顺序）
        self.logo_base_url = "https://codeberg.org/ou-yang/TV/raw/branch/main/LOGO/"
        
    def load_template(self):
        """加载频道模板文件"""
        if not os.path.exists(self.template_file):
            print(f"错误: 模板文件 {self.template_file} 不存在")
            return False
            
        current_category = None
        
        with open(self.template_file, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                    
                if "📡" in line and "#genre#" in line:
                    # 处理分类行
                    parts = line.split('#genre#')
                    if len(parts) > 0:
                        current_category = parts[0].replace("📡", "").strip().rstrip(',')
                        if current_category and current_category not in self.categories:
                            self.categories.append(current_category)
                            self.category_channels[current_category] = []
                elif current_category and "," in line:
                    # 处理频道行
                    parts = [p.strip() for p in line.split(",") if p.strip()]
                    if len(parts) > 0:
                        main_channel = parts[0]
                        aliases = parts

                        # 同一主频道只保留在最后一个分类中，避免输出重复
                        previous_category = self.main_channels.get(main_channel)
                        if previous_category and previous_category != current_category:
                            self.category_channels[previous_category] = [
                                channel for channel in self.category_channels[previous_category]
                                if channel != main_channel
                            ]

                        # 记录主频道分类
                        self.main_channels[main_channel] = current_category
                        
                        # 添加到分类下的频道列表
                        if main_channel not in self.category_channels[current_category]:
                            self.category_channels[current_category].append(main_channel)
                        
                        # 创建别名映射
                        for alias in aliases:
                            if alias not in self.channel_map:
                                self.channel_map[alias] = main_channel
        
        # 添加"其它"分类
        if "其它" not in self.categories:
            self.categories.append("其它")
            self.category_channels["其它"] = []
            
        print(f"加载模板: 共 {len(self.categories)} 个分类")
        for category in self.categories:
            print(f"  {category}: {len(self.category_channels.get(category, []))} 个主频道")
        
        return True
    
    def get_main_channel(self, channel_name):
        """根据别名获取主频道名称"""
        return self.channel_map.get(channel_name, channel_name)
    
    def add_unmatched_channel(self, channel_name):
        """把模板中没有的频道加入“其它”分类，避免生成时被静默丢弃"""
        channel_name = channel_name.strip()
        if not channel_name:
            return
        if "其它" not in self.categories:
            self.categories.append("其它")
            self.category_channels["其它"] = []
        if channel_name not in self.main_channels:
            self.main_channels[channel_name] = "其它"
        if channel_name not in self.category_channels["其它"]:
            self.category_channels["其它"].append(channel_name)
        if channel_name not in self.channel_map:
            self.channel_map[channel_name] = channel_name
    
    def get_category(self, channel_name):
        """根据频道名称获取分类"""
        main_channel = self.get_main_channel(channel_name)
        return self.main_channels.get(main_channel, "其它")
    
    def get_logo_url(self, channel_name):
        """获取频道台标URL"""
        main_channel = self.get_main_channel(channel_name)
        # 清理频道名中的特殊字符
        safe_name = main_channel.replace("/", "").replace("\\", "").replace(":", "")
        return f"{self.logo_base_url}{safe_name}.png"
    
    def get_all_main_channels(self):
        """获取所有主频道（按分类和顺序）"""
        result = []
        for category in self.categories:
            if category in self.category_channels:
                result.extend(self.category_channels[category])
        return result
    
    def get_channels_by_category(self, category):
        """获取指定分类下的所有主频道"""
        return self.category_channels.get(category, [])


# ====================== 批量测速函数 ======================
def batch_speed_test_optimized(channel_list, template, skip_speedtest=False):
    """测速并返回每个主频道的所有源（按速度排序）"""
    config = SpeedTestConfig()
    engine = SpeedTestEngine(config)

    # 按主频道分组，每个主频道可能有多个源
    channels_by_main = {}
    for channel_name, channel_url in channel_list:
        main_channel = template.get_main_channel(channel_name)
        channels_by_main.setdefault(main_channel, []).append((channel_name, channel_url))

    total_to_test = sum(len(sources) for sources in channels_by_main.values())
    all_channels = {}

    print(f"开始对 {total_to_test} 个频道源进行速度测试...")
    print("-" * 100)

    if skip_speedtest:
        # 本地/离线验证模式：保留原顺序，越靠前视为越快
        for main_channel, sources in channels_by_main.items():
            count = len(sources)
            all_channels[main_channel] = [
                (url, float(count - index)) for index, (_, url) in enumerate(sources)
            ]
    elif total_to_test:
        results = {main_channel: [] for main_channel in channels_by_main}
        tasks = [
            (main_channel, channel_name, channel_url)
            for main_channel, sources in channels_by_main.items()
            for channel_name, channel_url in sources
        ]
        completed = 0

        with ThreadPoolExecutor(max_workers=config.MAX_WORKERS) as executor:
            future_map = {
                executor.submit(
                    engine._get_speed_with_retry, channel_url, "freetv", channel_name
                ): (main_channel, channel_url)
                for main_channel, channel_name, channel_url in tasks
            }
            for future in as_completed(future_map):
                main_channel, channel_url = future_map[future]
                try:
                    speed = future.result()
                except Exception:
                    speed = 0.0
                results[main_channel].append((channel_url, speed))
                completed += 1
                if completed % 100 == 0 or completed == total_to_test:
                    done_sources = [item for items in results.values() for item in items]
                    passed = sum(
                        1 for _, speed in done_sources if speed >= config.SPEED_THRESHOLD
                    )
                    print(
                        f"\n📈 进度: {completed}/{total_to_test} 个源 "
                        f"({completed / total_to_test * 100:.1f}%) | 通过: {passed} 个源"
                    )

        for main_channel, source_results in results.items():
            # 相同速度时按 URL 排序，保证输出可重复
            source_results.sort(key=lambda item: (-item[1], item[0]))
            if source_results:
                all_channels[main_channel] = source_results
                fast_sources = [
                    item for item in source_results if item[1] >= config.SPEED_THRESHOLD
                ]
                print(
                    f"\n  📊 {main_channel} 测试结果: "
                    f"通过 {len(fast_sources)}/{len(source_results)} 个源"
                )
                for index, (url, speed) in enumerate(source_results[:3], 1):
                    status = "✅" if speed >= config.SPEED_THRESHOLD else "❌"
                    print(f"    {status} 第{index}名: {speed:7.1f}KB/s")

    engine.stats['total_tested'] = total_to_test
    engine.stats['passed'] = sum(
        1
        for sources in all_channels.values()
        for _, speed in sources
        if speed >= config.SPEED_THRESHOLD
    )
    engine.stats['failed'] = total_to_test - engine.stats['passed']

    stats = engine.get_stats()

    print("\n" + "=" * 100)
    print("🎉 速度测试完成!")
    print("=" * 100)
    print("📊 统计信息:")
    print(f"  总计测试: {stats['total_tested']} 个频道源")
    print(f"  通过测试: {stats['passed']} 个源 (速度 ≥ {config.SPEED_THRESHOLD} KB/s)")
    print(f"  失败: {stats['failed']} 个源")

    if stats['total_tested'] > 0:
        pass_rate = stats['passed'] / stats['total_tested'] * 100
        print(f"  通过率: {pass_rate:.1f}%")
        print(f"  平均速度: {stats['avg_speed']:.1f} KB/s")
        print(f"  最高速度: {stats['max_speed']:.1f} KB/s")
        min_speed = 0.0 if stats['min_speed'] == float('inf') else stats['min_speed']
        print(f"  最低速度: {min_speed:.1f} KB/s")

    print("=" * 100)

    return all_channels, stats


# ====================== 文件输出 ======================
def save_freetv_files(all_channels, template, epg_url, output_dir=DEFAULT_OUTPUT_DIR):
    """保存输出文件，并统计真正写入文件的频道和源数量"""
    os.makedirs(output_dir, exist_ok=True)

    utc_time = datetime.now(timezone.utc)
    beijing_time = utc_time + timedelta(hours=8)
    formatted_time = beijing_time.strftime("%Y%m%d %H:%M:%S")

    txt_file = os.path.join(output_dir, "freetv.txt")
    m3u_file = os.path.join(output_dir, "freetv.m3u")
    stats_file = os.path.join(output_dir, "freetv_stats.txt")

    txt_lines = ["#genre#", f"更新时间,{formatted_time}", ""]
    m3u_lines = [f'#EXTM3U x-tvg-url="{epg_url}"']

    written_channels = 0
    written_sources = 0
    category_stats = []

    # 按分类和模板顺序输出
    for category in template.categories:
        main_channels_in_category = template.get_channels_by_category(category)
        available_channels = [
            channel for channel in main_channels_in_category if channel in all_channels
        ]
        if not available_channels:
            continue

        safe_category = category.replace(',', '')
        txt_lines.append(f"{safe_category},#genre#")
        category_sources = 0

        for main_channel in available_channels:
            sources = all_channels.get(main_channel, [])
            if not sources:
                continue

            safe_main = main_channel.replace(',', '')
            logo_url = template.get_logo_url(main_channel)

            for url, _speed in sources:
                safe_url = url.replace(',', '')
                txt_lines.append(f"{safe_main},{safe_url}")
                m3u_lines.extend([
                    f'#EXTINF:-1 tvg-name="{safe_main}" tvg-logo="{logo_url}" '
                    f'group-title="{safe_category}", {safe_main}',
                    safe_url,
                ])
                category_sources += 1

        written_channels += len(available_channels)
        written_sources += category_sources
        category_stats.append(
            (category, len(available_channels), len(main_channels_in_category), category_sources)
        )

    with open(txt_file, 'w', encoding='utf-8') as f:
        f.write('\n'.join(txt_lines))
    with open(m3u_file, 'w', encoding='utf-8') as f:
        f.write('\n'.join(m3u_lines))

    print(f"已保存: {txt_file} ({written_sources} 个频道源)")
    print(f"已保存: {m3u_file} ({written_sources} 个频道源)")

    with open(stats_file, 'w', encoding='utf-8') as f:
        f.write(f"更新时间: {formatted_time}\n")
        f.write(f"总频道数: {written_channels}\n")
        f.write(f"总源数: {written_sources}\n")
        avg_sources = written_sources / written_channels if written_channels else 0
        f.write(f"平均每个频道源数: {avg_sources:.1f}\n")
        f.write("分类统计:\n")
        for category, available, total, sources in category_stats:
            f.write(f"  {category}: {available}/{total} 个频道, {sources} 个源\n")

    return txt_file, m3u_file, written_channels, written_sources


# ====================== 主程序 ======================
def clean_channel_name(name):
    """清理频道名称"""
    # 移除分辨率标签如[BD]、[HD]、[SD]、[VGA]等
    cleaned = re.sub(r'^\[[A-Z0-9]+\]\s*', '', name)
    # 移除开头和结尾的空格
    return cleaned.strip()

def decode_response(data):
    """兼容 UTF-8 / UTF-8 BOM / GB18030 编码的源列表"""
    for encoding in ('utf-8-sig', 'gb18030', 'utf-8'):
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    return data.decode('utf-8', errors='replace')


def parse_channel_text(text, source_label):
    """从 TXT/M3U 文本中解析 频道名,URL 条目"""
    channels = []
    for line in text.splitlines():
        line = line.strip()
        if not line or "#genre#" in line or "," not in line or "://" not in line:
            continue
        channel_name, channel_address = line.split(',', 1)
        channel_address = channel_address.strip()
        if channel_address.startswith(('http://', 'https://')):
            channels.append((clean_channel_name(channel_name), channel_address))
    print(f"从 {source_label} 解析到 {len(channels)} 个有效频道源")
    return channels


def fetch_channel_list_from_url(url, timeout=15):
    """从单个URL获取频道列表"""
    try:
        req = urllib.request.Request(url, headers=SpeedTestConfig.HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as response:
            data = response.read()
        return parse_channel_text(decode_response(data), url)
    except Exception as e:
        print(f"获取频道列表失败 {url}: {e}")
        return []


def load_channels_from_file(path):
    """从本地文件读取频道列表（用于离线验证或故障恢复）"""
    with open(path, 'rb') as f:
        text = decode_response(f.read())
    return parse_channel_text(text, path)

def main(argv=None):
    parser = argparse.ArgumentParser(description="IPTV 频道源测速与列表生成")
    parser.add_argument(
        "--source", action="append", dest="sources",
        help="频道源列表 URL，可重复指定；默认使用内置源",
    )
    parser.add_argument(
        "--local-file", help="从本地 TXT/M3U 读取频道源（离线验证/故障恢复）",
    )
    parser.add_argument(
        "--template", default=DEFAULT_TEMPLATE_FILE, help="频道模板文件路径",
    )
    parser.add_argument(
        "--output-dir", default=DEFAULT_OUTPUT_DIR, help="输出目录",
    )
    parser.add_argument(
        "--skip-speedtest", action="store_true",
        help="跳过网络测速，仅保留输入顺序（用于本地验证）",
    )
    args = parser.parse_args(argv)

    print("=" * 60)
    print("IPTV频道源处理脚本 (多源版本)")
    print("=" * 60)

    template = ChannelTemplate(args.template)
    if not template.load_template():
        return 1

    if args.local_file:
        print(f"\n从本地文件读取频道源: {args.local_file}")
        all_channels = load_channels_from_file(args.local_file)
    else:
        print("\n从网络源获取频道列表...")
        env_sources = os.environ.get("FREETV_SOURCE_URLS", "")
        source_urls = (
            args.sources
            or [url.strip() for url in env_sources.split(',') if url.strip()]
            or list(DEFAULT_SOURCE_URLS)
        )
        all_channels = []
        for url in source_urls:
            all_channels.extend(fetch_channel_list_from_url(url))

    print(f"合并后总共有 {len(all_channels)} 个频道源")
    if not all_channels:
        print("错误: 没有获取到任何频道源，请检查源 URL 或网络连接")
        return 1

    # 使用模板标准化频道名称；模板外的频道统一归入“其它”，不再丢弃
    print("\n使用模板标准化频道名称...")
    standardized_channels = []
    unmatched_count = 0
    for channel_name, channel_url in all_channels:
        main_channel = template.get_main_channel(channel_name)
        if main_channel in template.main_channels:
            standardized_channels.append((main_channel, channel_url))
        else:
            template.add_unmatched_channel(channel_name)
            standardized_channels.append((channel_name, channel_url))
            unmatched_count += 1

    print(f"标准化后频道源: {len(standardized_channels)} 个")
    print(f"模板外已归入“其它”: {unmatched_count} 个")

    print("\n开始速度测试...")
    all_channels_with_speeds, _stats = batch_speed_test_optimized(
        standardized_channels, template, skip_speedtest=args.skip_speedtest
    )

    print("\n生成输出文件...")
    txt_file, m3u_file, written_channels, written_sources = save_freetv_files(
        all_channels_with_speeds, template, DEFAULT_EPG_URL, output_dir=args.output_dir
    )

    print("\n" + "=" * 60)
    print("处理完成!")
    print("=" * 60)
    print(f"原始频道源: {len(all_channels)}")
    print(f"测速后频道数: {len(all_channels_with_speeds)}")
    print(f"写入文件频道数: {written_channels}")
    print(f"写入文件源数: {written_sources}")

    print("\n分类统计:")
    for category in template.categories:
        configured = template.category_channels.get(category, [])
        if not configured:
            continue
        available = [c for c in configured if c in all_channels_with_speeds]
        source_count = sum(len(all_channels_with_speeds[c]) for c in available)
        print(f"  {category}: {len(available)}/{len(configured)} 个频道, {source_count} 个源")

    channel_source_counts = [
        (channel, len(sources)) for channel, sources in all_channels_with_speeds.items()
    ]
    channel_source_counts.sort(key=lambda item: (-item[1], item[0]))
    print("\n源最多的10个频道:")
    for index, (channel, count) in enumerate(channel_source_counts[:10], 1):
        print(f"  {index:2d}. {channel[:30]:<30} - {count:3d} 个源 ({template.get_category(channel)})")

    print("\n输出文件:")
    print(f"  {txt_file}")
    print(f"  {m3u_file}")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
