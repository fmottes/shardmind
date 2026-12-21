"""Single source of truth for the MCP tool surface."""

from __future__ import annotations

import inspect
import types
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import Annotated, Any, Union, get_args, get_origin, get_type_hints

from pydantic import BaseModel, BeforeValidator, ConfigDict, ValidationError, create_model

from shardmind.errors import InvalidInputError


@dataclass(frozen=True)
class ToolSpec:
    method_name: str
    exported_name: str
    aliases: tuple[str, ...]
    read_only: bool = False
    destructive: bool = False
    idempotent: bool = False
    open_world: bool = False

    def all_names(self) -> tuple[str, ...]:
        return (self.exported_name, *self.aliases)


def tool_spec(
    exported_name: str,
    *aliases: str,
    read_only: bool = False,
    destructive: bool = False,
    idempotent: bool = False,
    open_world: bool = False,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        fn.__tool_spec__ = ToolSpec(  # type: ignore[attr-defined]
            method_name=fn.__name__,
            exported_name=exported_name,
            aliases=aliases,
            read_only=read_only,
            destructive=destructive,
            idempotent=idempotent,
            open_world=open_world,
        )
        return fn

    return decorator


_TOOL_SPEC_CACHE: dict[type[Any], tuple[ToolSpec, ...]] = {}


def iter_tool_specs(tool_cls: type[Any]) -> tuple[ToolSpec, ...]:
    cached = _TOOL_SPEC_CACHE.get(tool_cls)
    if cached is not None:
        return cached
    specs: list[ToolSpec] = []
    for _, member in inspect.getmembers(tool_cls):
        spec = getattr(member, "__tool_spec__", None)
        if isinstance(spec, ToolSpec):
            specs.append(spec)
    result = tuple(sorted(specs, key=lambda spec: spec.exported_name))
    _TOOL_SPEC_CACHE[tool_cls] = result
    return result


def dispatch_table(tools: object) -> dict[str, Callable[..., Any]]:
    mapping: dict[str, Callable[..., Any]] = {}
    for spec in iter_tool_specs(type(tools)):
        method = getattr(tools, spec.method_name)
        for name in spec.all_names():
            mapping[name] = method
    return mapping


def _make_no_bool_validator(param_name: str) -> Callable[[Any], Any]:
    def validate_not_bool(value: Any) -> Any:
        if isinstance(value, bool):
            raise ValueError(f"{param_name} must be an integer, not a boolean.")
        return value

    return validate_not_bool


def _uses_int_without_bool(annotation: Any) -> bool:
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return bool(args) and _uses_int_without_bool(args[0])
    if origin in (Union, types.UnionType):
        args = get_args(annotation)
        if any(arg is bool for arg in args):
            return False
        return any(_uses_int_without_bool(arg) for arg in args)
    return annotation is int


def _with_no_bool_validator(annotation: Any, param_name: str) -> Any:
    if not _uses_int_without_bool(annotation):
        return annotation
    validator = BeforeValidator(_make_no_bool_validator(param_name))
    if get_origin(annotation) is Annotated:
        base, *meta = get_args(annotation)
        return Annotated[(base, validator, *meta)]
    return Annotated[annotation, validator]


@cache
def _build_validator_model(func: Callable[..., Any]) -> type[BaseModel]:
    hints = get_type_hints(func, include_extras=True)
    fields: dict[str, Any] = {}
    for param in inspect.signature(func).parameters.values():
        if param.name == "self":
            continue
        annotation = hints.get(param.name, Any)
        annotation = _with_no_bool_validator(annotation, param.name)
        default = ... if param.default is inspect.Parameter.empty else param.default
        fields[param.name] = (annotation, default)
    model_name = f"{getattr(func, '__name__', 'Tool')}Args"
    return create_model(
        model_name,
        __config__=ConfigDict(extra="forbid", arbitrary_types_allowed=True),
        **fields,
    )


def _validator_model_for(method: Callable[..., Any]) -> type[BaseModel]:
    func = getattr(method, "__func__", method)
    return _build_validator_model(func)


def _format_validation_error(exc: ValidationError) -> str:
    parts: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err.get("loc", ()))
        msg = err.get("msg", "Invalid input.")
        parts.append(f"{loc}: {msg}" if loc else msg)
    return "; ".join(parts) or "Invalid input."


def invoke_registered_tool(tools: object, tool_name: str, payload: dict[str, Any]) -> Any:
    if not isinstance(payload, dict):
        raise InvalidInputError("Payload must be a JSON object.")
    method = dispatch_table(tools).get(tool_name)
    if method is None:
        raise InvalidInputError(f"Unsupported tool '{tool_name}'.")
    signature = inspect.signature(method)
    try:
        bound = signature.bind(**payload)
    except TypeError as exc:
        raise InvalidInputError(str(exc)) from exc
    validator_model = _validator_model_for(method)
    try:
        validated = validator_model.model_validate(dict(bound.arguments))
    except ValidationError as exc:
        raise InvalidInputError(_format_validation_error(exc)) from exc
    validated_kwargs = {name: getattr(validated, name) for name in bound.arguments}
    return method(**validated_kwargs)
