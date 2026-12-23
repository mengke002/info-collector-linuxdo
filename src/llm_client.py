"""LLM客户端模块
支持多供应商 OpenAI compatible 客户端池、跨渠道主备回退以及 streaming 重试机制
"""
import logging
import time
from typing import Any, Dict, List, Optional, Tuple, Union
from openai import OpenAI

try:
    from .config import config
except ImportError:
    from config import config

ModelTarget = Union[str, Dict[str, str]]
ModelSlotOrTarget = Union[ModelTarget, List[ModelTarget]]


class LLMClient:
    """统一的多供应商 LLM 客户端，支持路由、槽位回退和重试机制"""

    def __init__(self, app_config=None):
        self.logger = logging.getLogger(__name__)
        cfg = app_config or config

        llm_config = cfg.get_llm_config()
        self.default_provider: str = llm_config['default_provider']
        self.providers: Dict[str, Dict[str, Any]] = llm_config['providers']
        self.max_tokens: int = int(llm_config.get('max_tokens', 20000))
        self.timeout: float = float(llm_config.get('request_timeout', 300))

        self.report_model_slots: List[List[Dict[str, str]]] = llm_config.get('report_model_slots', [])
        self.models: List[str] = llm_config.get('models', [])
        self.model: str = self.models[0] if self.models else ''
        self.priority_model: Optional[str] = self.models[1] if len(self.models) > 1 else None

        self.clients: Dict[str, OpenAI] = {}
        for provider_name, pcfg in self.providers.items():
            provider_timeout = float(pcfg['timeout']) if pcfg.get('timeout') else self.timeout
            self.clients[provider_name] = OpenAI(
                api_key=pcfg['api_key'],
                base_url=pcfg['base_url'],
                timeout=provider_timeout,
            )

        if not self.clients:
            raise ValueError(
                "未找到任何可用的 LLM 供应商配置。"
                "请通过环境变量 LLM_PROVIDERS_JSON（或 config.ini 中的 [llm.provider.<name>]）配置至少一个已启用的供应商。"
            )

        self.logger.info(
            f"LLM多供应商客户端初始化成功 - Providers: {list(self.clients.keys())}, "
            f"Models: {self.models}, Max Tokens: {self.max_tokens}"
        )

    def _normalize_target(self, target: ModelTarget) -> Dict[str, str]:
        if isinstance(target, dict):
            provider = str(target.get('provider') or self.default_provider).strip().lower()
            model = str(target.get('model') or '').strip()
            if not model:
                raise ValueError(f"模型配置缺少 model 字段: {target}")
            return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

        text = str(target).strip()
        if not text:
            raise ValueError("模型名称不能为空")

        if '::' in text:
            provider, model = text.split('::', 1)
            provider = provider.strip().lower()
            model = model.strip()
        else:
            provider = self.default_provider
            model = text

        if not provider or not model:
            raise ValueError(f"无效的模型路由格式: {target}")

        return {'provider': provider, 'model': model, 'spec': f'{provider}::{model}'}

    def _normalize_candidates(self, target_or_list: ModelSlotOrTarget) -> List[Dict[str, str]]:
        raw_items: List[ModelTarget] = []
        if isinstance(target_or_list, list):
            for item in target_or_list:
                if isinstance(item, str) and '|' in item:
                    raw_items.extend([p.strip() for p in item.split('|') if p.strip()])
                else:
                    raw_items.append(item)
        elif isinstance(target_or_list, str) and '|' in target_or_list:
            raw_items.extend([p.strip() for p in target_or_list.split('|') if p.strip()])
        else:
            raw_items.append(target_or_list)

        candidates: List[Dict[str, str]] = []
        seen = set()
        for item in raw_items:
            normalized = self._normalize_target(item)
            if normalized['spec'] not in seen:
                seen.add(normalized['spec'])
                candidates.append(normalized)
        return candidates

    def _resolve_client(self, target: ModelTarget) -> Tuple[str, str, str, OpenAI, int]:
        normalized = self._normalize_target(target)
        provider = normalized['provider']
        model_name = normalized['model']
        spec = normalized['spec']

        client = self.clients.get(provider)
        if client is None:
            available = ', '.join(sorted(self.clients.keys()))
            raise ValueError(f"模型 {spec} 指向的供应商 '{provider}' 未启用或未配置（当前可用: {available}）")

        provider_max_tokens = self.providers.get(provider, {}).get('max_tokens')
        max_tokens = int(provider_max_tokens) if provider_max_tokens else self.max_tokens
        return provider, model_name, spec, client, max_tokens

    def analyze_content(
        self,
        content: str,
        prompt_template: str,
        max_retries: int = 3,
        model_override: Optional[ModelSlotOrTarget] = None,
    ) -> Dict[str, Any]:
        """使用streaming方式分析内容，支持跨渠道路由与槽位回退"""
        prompt = prompt_template.format(content=content)

        if model_override is not None:
            candidates = self._normalize_candidates(model_override)
            self.logger.info(f"使用指定模型/槽位执行LLM分析: {[c['spec'] for c in candidates]}")
        else:
            candidates = self._normalize_candidates(self.models) if self.models else []

        if not candidates:
            return {'success': False, 'error': '未配置任何可用的 LLM 模型'}

        last_response: Dict[str, Any] = {'success': False, 'error': '所有模型均调用失败'}
        for index, candidate in enumerate(candidates):
            result = self._make_request(prompt, candidate, 0.3, max_retries)
            if result.get('success'):
                return result

            last_response = result
            if index < len(candidates) - 1:
                fallback_target = candidates[index + 1]['spec']
                self.logger.warning(
                    f"模型 {candidate['spec']} 在 {max_retries} 次尝试后失败，将回退至 {fallback_target}"
                )

        return last_response

    def _make_request(self, prompt: str, model_target: ModelTarget, temperature: float, max_retries: int = 3) -> Dict[str, Any]:
        try:
            provider, model_name, model_spec, client, max_tokens = self._resolve_client(model_target)
        except Exception as e:
            return {'success': False, 'error': str(e), 'model': str(model_target)}

        for attempt in range(max_retries):
            try:
                self.logger.info(f"调用LLM: {model_spec} (尝试 {attempt + 1}/{max_retries})")
                self.logger.info(f"提示词长度: {len(prompt)} 字符")

                response = client.chat.completions.create(
                    model=model_name,
                    messages=[
                        {'role': 'system', 'content': '你是一个专业的内容分析师，擅长总结和提取关键信息。'},
                        {'role': 'user', 'content': prompt},
                    ],
                    temperature=temperature,
                    max_tokens=max_tokens,
                    stream=True,
                )

                full_content = ""
                reasoning_content_full = ""
                chunk_count = 0

                for chunk in response:
                    chunk_count += 1
                    try:
                        choices = getattr(chunk, 'choices', None)
                        if not choices:
                            continue
                        delta = choices[0].delta
                        reasoning_content = (
                            getattr(delta, 'reasoning_content', None)
                            or getattr(delta, 'thought', None)
                            or getattr(delta, 'reasoning', None)
                        )
                        content_chunk = getattr(delta, 'content', None)

                        if reasoning_content:
                            reasoning_content_full += reasoning_content
                        if content_chunk:
                            full_content += content_chunk
                    except Exception as chunk_error:
                        self.logger.warning(f"Chunk {chunk_count} 处理异常，已跳过: {chunk_error}")
                        continue

                self.logger.info(
                    f"LLM调用完成 [{model_spec}] - 处理 {chunk_count} 个chunks，内容长度: {len(full_content)} 字符"
                )

                clean_content = full_content.strip()
                if not clean_content and reasoning_content_full.strip():
                    clean_content = reasoning_content_full.strip()

                if not clean_content:
                    raise ValueError("LLM返回空响应")

                return {
                    'success': True,
                    'content': clean_content,
                    'model': model_name,
                    'provider': provider,
                    'model_spec': model_spec,
                    'attempt': attempt + 1,
                }
            except Exception as e:
                error_msg = f"LLM调用失败 [{model_spec}] (尝试 {attempt + 1}/{max_retries}): {str(e)}"
                self.logger.error(error_msg)

                if attempt == max_retries - 1:
                    self.logger.error(error_msg, exc_info=True)
                    return {
                        'success': False,
                        'error': error_msg,
                        'model': model_name,
                        'provider': provider,
                        'model_spec': model_spec,
                        'total_attempts': max_retries,
                    }

                wait_time = (attempt + 1) * 2
                self.logger.info(f"等待 {wait_time} 秒后重试...")
                time.sleep(wait_time)

        return {'success': False, 'error': f'LLM调用失败 [{model_spec}]', 'model': model_name, 'provider': provider, 'model_spec': model_spec}


# 全局LLM客户端实例
try:
    llm_client = LLMClient()
except Exception as e:
    logging.getLogger(__name__).warning(f"LLM客户端初始化失败: {e}")
    llm_client = None
