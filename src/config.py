import os
import re
import json
import logging
import configparser
from typing import Dict, Any, List, Optional
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

class Config:
    """
    配置加载器，负责从环境变量、config.ini文件和默认值中读取配置。
    优先级：环境变量 > config.ini配置 > 默认值
    """
    def __init__(self):
        # 在本地开发环境中，可以加载.env文件
        load_dotenv()
        
        # 读取config.ini文件，使用绝对路径
        self.config_parser = configparser.ConfigParser()
        self.config_file = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'config.ini')
        
        # 如果config.ini文件存在，则读取
        if os.path.exists(self.config_file):
            try:
                self.config_parser.read(self.config_file, encoding='utf-8')
            except (configparser.Error, UnicodeDecodeError):
                pass
    
    def _get_config_value(self, section: str, key: str, env_var: str, default_value: Any, value_type=str) -> Any:
        """
        按优先级获取配置值：环境变量(非空) > config.ini(非空) > 默认值
        """
        # 1. 优先检查环境变量
        env_value = os.getenv(env_var)
        if env_value is not None and env_value.strip() != '':
            try:
                return value_type(env_value.strip()) if value_type is str else value_type(env_value)
            except (ValueError, TypeError):
                return default_value

        # 2. 检查config.ini文件
        try:
            if self.config_parser.has_section(section) and self.config_parser.has_option(section, key):
                config_value = self.config_parser.get(section, key)
                if config_value is not None and config_value.strip() != '':
                    try:
                        return value_type(config_value.strip()) if value_type is str else value_type(config_value)
                    except (ValueError, TypeError):
                        return default_value
        except (configparser.Error, UnicodeDecodeError):
            pass

        # 3. 返回默认值
        return default_value

    @staticmethod
    def _parse_bool(value: Any, default: bool = False) -> bool:
        if isinstance(value, bool):
            return value
        if value is None:
            return default
        text = str(value).strip().lower()
        if text in ('true', '1', 'yes', 'on'):
            return True
        if text in ('false', '0', 'no', 'off'):
            return False
        return default

    @staticmethod
    def _parse_model_spec(raw_spec: str, default_provider: str) -> Optional[Dict[str, str]]:
        if not raw_spec:
            return None
        cleaned = raw_spec.strip()
        if not cleaned:
            return None
        if '::' in cleaned:
            provider, model = cleaned.split('::', 1)
            provider = provider.strip().lower()
            model = model.strip()
        else:
            provider = default_provider.strip().lower()
            model = cleaned
        if not provider or not model:
            return None
        return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

    def _parse_report_slots(
        self,
        raw_value: str,
        default_provider: str,
        active_providers: Dict[str, Dict[str, Any]]
    ) -> List[List[Dict[str, str]]]:
        """解析报告并行槽位配置：逗号分隔并行报告位，竖线(|)分隔单报告位内回退模型"""
        if not raw_value:
            return []

        slots: List[List[Dict[str, str]]] = []
        seen_primary_specs = set()

        for raw_slot in re.split(r'[,\n]+', raw_value):
            slot_text = raw_slot.strip()
            if not slot_text:
                continue

            slot_candidates: List[Dict[str, str]] = []
            seen_in_slot = set()
            for candidate_text in slot_text.split('|'):
                parsed = self._parse_model_spec(candidate_text, default_provider)
                if not parsed:
                    continue
                spec = parsed['spec']
                if spec in seen_in_slot:
                    continue
                if parsed['provider'] not in active_providers:
                    logger.warning(
                        f"[report_models] 跳过模型 {spec}：供应商 '{parsed['provider']}' 未启用或缺少 base_url/api_key"
                    )
                    continue
                seen_in_slot.add(spec)
                slot_candidates.append(parsed)

            if not slot_candidates:
                continue

            primary_spec = slot_candidates[0]['spec']
            if primary_spec in seen_primary_specs:
                continue
            seen_primary_specs.add(primary_spec)
            slots.append(slot_candidates)

        return slots

    def _load_llm_providers(self) -> Dict[str, Dict[str, Any]]:
        """加载并合并多供应商配置：config.ini < LLM_PROVIDERS_JSON < LLM_PROVIDER_<NAME>_*"""
        providers: Dict[str, Dict[str, Any]] = {}

        provider_prefix = 'llm.provider.'
        for section in self.config_parser.sections():
            if not section.lower().startswith(provider_prefix):
                continue
            provider_name = section[len(provider_prefix):].strip().lower()
            if not provider_name:
                continue
            entry = providers.setdefault(provider_name, {
                'name': provider_name,
                'enabled': True,
                'base_url': '',
                'api_key': '',
                'timeout': None,
                'max_tokens': None,
            })
            if self.config_parser.has_option(section, 'enabled'):
                entry['enabled'] = self._parse_bool(self.config_parser.get(section, 'enabled'), default=True)
            if self.config_parser.has_option(section, 'base_url'):
                base_url = self.config_parser.get(section, 'base_url').strip()
                if base_url:
                    entry['base_url'] = base_url
            if self.config_parser.has_option(section, 'api_key'):
                api_key = self.config_parser.get(section, 'api_key').strip()
                if api_key:
                    entry['api_key'] = api_key
            if self.config_parser.has_option(section, 'timeout'):
                raw_timeout = self.config_parser.get(section, 'timeout').strip()
                if raw_timeout:
                    try:
                        entry['timeout'] = float(raw_timeout)
                    except ValueError:
                        pass
            if self.config_parser.has_option(section, 'max_tokens'):
                raw_max_tokens = self.config_parser.get(section, 'max_tokens').strip()
                if raw_max_tokens:
                    try:
                        entry['max_tokens'] = int(raw_max_tokens)
                    except ValueError:
                        pass

        providers_json_raw = os.getenv('LLM_PROVIDERS_JSON')
        if providers_json_raw and providers_json_raw.strip():
            try:
                parsed_json = json.loads(providers_json_raw)
                if not isinstance(parsed_json, dict):
                    raise ValueError("LLM_PROVIDERS_JSON 顶层必须是 JSON 对象")
                for raw_name, cfg in parsed_json.items():
                    if not isinstance(cfg, dict):
                        continue
                    provider_name = str(raw_name).strip().lower()
                    if not provider_name:
                        continue
                    entry = providers.setdefault(provider_name, {
                        'name': provider_name,
                        'enabled': True,
                        'base_url': '',
                        'api_key': '',
                        'timeout': None,
                        'max_tokens': None,
                    })
                    if 'enabled' in cfg and cfg['enabled'] is not None:
                        entry['enabled'] = self._parse_bool(cfg['enabled'], default=entry['enabled'])
                    if cfg.get('base_url'):
                        entry['base_url'] = str(cfg['base_url']).strip()
                    if cfg.get('api_key'):
                        entry['api_key'] = str(cfg['api_key']).strip()
                    if cfg.get('timeout') is not None and str(cfg['timeout']).strip() != '':
                        try:
                            entry['timeout'] = float(cfg['timeout'])
                        except (ValueError, TypeError):
                            pass
                    if cfg.get('max_tokens') is not None and str(cfg['max_tokens']).strip() != '':
                        try:
                            entry['max_tokens'] = int(cfg['max_tokens'])
                        except (ValueError, TypeError):
                            pass
            except (json.JSONDecodeError, ValueError) as e:
                raise ValueError(f"环境变量 LLM_PROVIDERS_JSON 解析失败: {e}") from e

        env_pattern = re.compile(r'^LLM_PROVIDER_([A-Z0-9_]+)_(API_KEY|BASE_URL|ENABLED|TIMEOUT|MAX_TOKENS)$')
        for env_key, env_val in os.environ.items():
            if env_val is None or env_val.strip() == '':
                continue
            match = env_pattern.match(env_key)
            if not match:
                continue
            provider_name = match.group(1).lower()
            field = match.group(2)
            entry = providers.setdefault(provider_name, {
                'name': provider_name,
                'enabled': True,
                'base_url': '',
                'api_key': '',
                'timeout': None,
                'max_tokens': None,
            })
            val = env_val.strip()
            if field == 'API_KEY':
                entry['api_key'] = val
            elif field == 'BASE_URL':
                entry['base_url'] = val
            elif field == 'ENABLED':
                entry['enabled'] = self._parse_bool(val, default=entry['enabled'])
            elif field == 'TIMEOUT':
                try:
                    entry['timeout'] = float(val)
                except ValueError:
                    pass
            elif field == 'MAX_TOKENS':
                try:
                    entry['max_tokens'] = int(val)
                except ValueError:
                    pass

        return providers

    def get_database_config(self) -> Dict[str, Any]:
        """获取数据库配置，优先级：环境变量 > config.ini > 默认值。"""
        config = {
            'host': self._get_config_value('database', 'host', 'DB_HOST', None),
            'user': self._get_config_value('database', 'user', 'DB_USER', None),
            'password': self._get_config_value('database', 'password', 'DB_PASSWORD', None),
            'database': self._get_config_value('database', 'database', 'DB_NAME', None),
            'port': self._get_config_value('database', 'port', 'DB_PORT', 3306, int),
            'ssl_mode': self._get_config_value('database', 'ssl_mode', 'DB_SSL_MODE', 'disabled')
        }
        if not all([config['host'], config['user'], config['password'], config['database']]):
            raise ValueError("数据库核心配置 (host, user, password, database) 必须在环境变量或config.ini中设置。")
        return config

    def get_crawler_config(self) -> Dict[str, Any]:
        """获取爬虫配置，优先级：环境变量 > config.ini > 默认值。"""
        return {
            # General settings
            'scan_pages': self._get_config_value('crawler', 'scan_pages', 'CRAWLER_SCAN_PAGES', 4, int),
            'delay_seconds': self._get_config_value('crawler', 'delay_seconds', 'CRAWLER_DELAY_SECONDS', 2.0, float),
            'max_retries': self._get_config_value('crawler', 'max_retries', 'CRAWLER_MAX_RETRIES', 4, int),
            'timeout_seconds': self._get_config_value('crawler', 'timeout_seconds', 'CRAWLER_TIMEOUT_SECONDS', 30, int),

            # Concurrency settings
            'max_concurrent_boards': self._get_config_value('crawler', 'max_concurrent_boards', 'CRAWLER_MAX_CONCURRENT_BOARDS', 2, int),
            'max_concurrent_pages': self._get_config_value('crawler', 'max_concurrent_pages', 'CRAWLER_MAX_CONCURRENT_PAGES', 2, int),
            'max_concurrent_details': self._get_config_value('crawler', 'max_concurrent_details', 'CRAWLER_MAX_CONCURRENT_DETAILS', 3, int),

            # Proxy Support (Optional)
            'proxy': self._get_config_value('crawler', 'proxy', 'CRAWLER_PROXY', None, str)
        }

    def get_data_retention_days(self) -> int:
        """获取数据保留天数，优先级：环境变量 > config.ini > 默认值。"""
        return self._get_config_value('data_retention', 'days', 'DATA_RETENTION_DAYS', 120, int)

    def get_logging_config(self) -> Dict[str, str]:
        """获取日志配置，优先级：环境变量 > config.ini > 默认值。"""
        return {
            'log_level': self._get_config_value('logging', 'log_level', 'LOGGING_LOG_LEVEL', 'INFO'),
            'log_file': self._get_config_value('logging', 'log_file', 'LOGGING_LOG_FILE', 'crawler.log')
        }

    def get_target_urls(self) -> Dict[str, str]:
        """
        获取目标板块URL，优先级：环境变量 > config.ini > 默认值。
        环境变量格式: TARGETS="name1=url1;name2=url2"
        config.ini格式: 在[targets] section中配置
        """
        # 1. 优先从环境变量读取
        env_targets_str = os.getenv('TARGETS')
        if env_targets_str:
            targets = self._parse_targets_string(env_targets_str, "TARGETS环境变量")
            if targets:
                return targets
        
        # 2. 从config.ini文件读取
        targets = self._parse_targets_from_config()
        if targets:
            return targets
        
        # 3. 使用默认值
        default_targets = {
            '人工智能': 'https://linux.do/tag/%E4%BA%BA%E5%B7%A5%E6%99%BA%E8%83%BD',
            #'开发调优': 'https://linux.do/c/develop/4',
            #'前沿快讯': 'https://linux.do/c/news/34',
            #'福利羊毛': 'https://linux.do/c/welfare/36'
        }
        return default_targets
    
    def _parse_comma_separated_list(self, raw_value: str) -> List[str]:
        """Parse comma separated model list, keeping order and removing blanks."""
        if not raw_value:
            return []

        items: List[str] = []
        for item in raw_value.split(','):
            value = item.strip()
            if value and value not in items:
                items.append(value)
        return items

    def _parse_targets_string(self, targets_str: str, source_name: str) -> Dict[str, str]:
        """解析目标URL字符串"""
        if not targets_str:
            return {}
        
        targets = {}
        try:
            # 去除可能存在的前后引号
            targets_str = targets_str.strip('\'"')
            pairs = targets_str.split(';')
            for pair in pairs:
                if '=' in pair:
                    name, url = pair.split('=', 1)
                    if name.strip() and url.strip():
                        targets[name.strip()] = url.strip()
        except Exception as e:
            raise ValueError(f"解析{source_name}时出错: {e}")
        
        if not targets:
            raise ValueError(f"{source_name}解析后为空，请检查格式。")

        return targets
    
    def _parse_targets_from_config(self) -> Dict[str, str]:
        """从config.ini文件解析目标URL"""
        targets = {}
        try:
            if self.config_parser.has_section('targets'):
                for key, value in self.config_parser.items('targets'):
                    if key.strip() and value.strip():
                        targets[key.strip()] = value.strip()
        except (configparser.Error, UnicodeDecodeError):
            pass
        
        return targets
    
    def get_llm_config(self) -> Dict[str, Any]:
        """获取多供应商 LLM 配置，优先级：环境变量 > config.ini > 默认值。
        注意：crawl/cleanup/stats/analysis 等非 LLM 任务导入模块时会读取 max_content_length 等基础配置，
        因此未配置供应商时不在此处抛异常，统一交由 LLMClient 初始化时校验。
        """
        all_providers = self._load_llm_providers()
        active_providers = {
            name: cfg
            for name, cfg in all_providers.items()
            if cfg.get('enabled', True) and cfg.get('base_url') and cfg.get('api_key')
        }

        fallback_provider = next(iter(active_providers.keys())) if active_providers else ''
        default_provider = self._get_config_value(
            'llm', 'default_provider', 'LLM_DEFAULT_PROVIDER', fallback_provider, str
        ).lower()

        models_raw = self._get_config_value('llm', 'report_models', 'LLM_REPORT_MODELS', '', str)
        report_model_slots = (
            self._parse_report_slots(models_raw, default_provider, active_providers)
            if active_providers
            else []
        )
        slot_strings = [" | ".join(item['spec'] for item in slot) for slot in report_model_slots]

        primary_model = slot_strings[0] if slot_strings else ''
        secondary_model = slot_strings[1] if len(slot_strings) > 1 else None

        return {
            'default_provider': default_provider,
            'providers': active_providers,
            'all_providers': all_providers,
            'report_model_slots': report_model_slots,
            'models': slot_strings,
            'report_models': slot_strings,
            'openai_model': primary_model,
            'priority_model': secondary_model,
            'max_content_length': self._get_config_value('llm', 'max_content_length', 'LLM_MAX_CONTENT_LENGTH', 380000, int),
            'max_tokens': self._get_config_value('llm', 'max_tokens', 'LLM_MAX_TOKENS', 20000, int),
            'request_timeout': self._get_config_value('llm', 'request_timeout', 'LLM_REQUEST_TIMEOUT', 300, int),
        }

    def get_report_config(self) -> Dict[str, Any]:
        """获取报告生成配置，优先级：环境变量 > config.ini > 默认值。"""
        return {
            # 深度洞察报告配置
            'top_topics_per_category': self._get_config_value('report', 'top_topics_per_category', 'REPORT_TOP_TOPICS', 45, int),

            # 日报资讯配置 - 智能筛选
            'light_report_topics_limit': self._get_config_value('report', 'light_report_topics_limit', 'LIGHT_REPORT_TOPICS_LIMIT', 100, int),

            # 日报资讯价值评分权重（总和应为1.0）
            'light_report_hotness_weight': self._get_config_value('report', 'light_report_hotness_weight', 'LIGHT_REPORT_HOTNESS_WEIGHT', 0.4, float),
            'light_report_engagement_weight': self._get_config_value('report', 'light_report_engagement_weight', 'LIGHT_REPORT_ENGAGEMENT_WEIGHT', 0.3, float),
            'light_report_recency_weight': self._get_config_value('report', 'light_report_recency_weight', 'LIGHT_REPORT_RECENCY_WEIGHT', 0.2, float),
            'light_report_content_quality_weight': self._get_config_value('report', 'light_report_content_quality_weight', 'LIGHT_REPORT_CONTENT_QUALITY_WEIGHT', 0.1, float)
        }

    def get_notion_config(self) -> Dict[str, Any]:
        """获取Notion配置，优先级：环境变量 > config.ini > 默认值。"""
        return {
            'integration_token': self._get_config_value('notion', 'integration_token', 'NOTION_INTEGRATION_TOKEN', None),
            'parent_page_id': self._get_config_value('notion', 'parent_page_id', 'NOTION_PARENT_PAGE_ID', None)
        }

# 创建一个全局配置实例，供其他模块使用
config = Config()
