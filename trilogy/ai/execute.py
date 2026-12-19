from trilogy import Environment
from trilogy.ai.conversation import Conversation
from trilogy.ai.enums import Provider
from trilogy.ai.providers.base import LLMProvider


def build_provider(
    provider: Provider, model: str, secret: str | None = None
) -> LLMProvider:
    if provider == Provider.OPENAI:
        from trilogy.ai.providers.openai import OpenAIProvider

        return OpenAIProvider(name="openai", api_key=secret, model=model)
    elif provider == Provider.ANTHROPIC:
        from trilogy.ai.providers.anthropic import AnthropicProvider

        return AnthropicProvider(name="anthropic", api_key=secret, model=model)
    elif provider == Provider.GOOGLE:
        from trilogy.ai.providers.google import GoogleProvider

        return GoogleProvider(name="google", api_key=secret, model=model)
    elif provider == Provider.OPENROUTER:
        from trilogy.ai.providers.openrouter import OpenRouterProvider

        return OpenRouterProvider(name="openrouter", api_key=secret, model=model)
    elif provider == Provider.DEEPSEEK:
        from trilogy.ai.providers.deepseek import DeepSeekProvider

        return DeepSeekProvider(name="deepseek", api_key=secret, model=model)
    raise ValueError(f"Unsupported provider: {provider}")


def text_to_query(
    environment: Environment,
    user_input: str,
    provider: Provider,
    model: str,
    secret: str | None = None,
) -> str:
    conversation = Conversation.create(provider=build_provider(provider, model, secret))
    return conversation.generate_query(user_input=user_input, environment=environment)
