"""AgentArk bounded policy language, NOT Python execution or an OS sandbox.

Only ``ast.parse`` is used to read syntax. An explicit allowlist is translated to
immutable instructions and evaluated manually. No model-controlled code object,
Python callable, attribute, filesystem, network, or Godot object is exposed.
See docs/POLICY_LANGUAGE.md for semantics, limits, and integration authority.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass, fields
import hashlib
import json
import math
import re
from typing import Any


LANGUAGE = "agentark.policy/0.1"


class PolicyError(Exception):
    """Stable, value-free diagnostic; never embeds source or observation values."""

    def __init__(self, code: str, phase: str, line: int | None = None,
                 column: int | None = None):
        self.code, self.phase, self.line, self.column = code, phase, line, column
        super().__init__(code)

    def as_dict(self) -> dict:
        return {"code": self.code, "phase": self.phase,
                "line": self.line, "column": self.column}


@dataclass(frozen=True, slots=True)
class PolicyLimits:
    """Trusted host configuration; defaults are hard ceilings, only reducible."""

    max_source_bytes: int = 32_768
    max_ast_nodes: int = 4_096
    max_ast_depth: int = 64
    fuel: int = 100_000
    max_loop_iterations: int = 1_024
    max_variables: int = 128
    max_value_nodes: int = 8_192
    max_value_depth: int = 32
    max_value_bytes: int = 262_144
    max_container_items: int = 512
    max_string_bytes: int = 4_096
    max_abs_number: int = 1_000_000_000_000

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if type(value) is not int or not 1 <= value <= field.default:
                raise PolicyError("limits_invalid", "config")


_DEFAULT_LIMITS = PolicyLimits()
_BUILTINS = frozenset(("len", "min", "max", "abs", "range"))
_IDENTIFIER = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}\Z", re.ASCII)


@dataclass(frozen=True, slots=True)
class _Value:
    # Containers hold tuples of immutable values, never mutable host objects.
    kind: str
    data: Any
    nodes: int
    depth: int
    size: int  # ASCII-escaped compact JSON bytes, counting repeated references.


@dataclass(frozen=True, slots=True)
class _Instruction:
    op: str
    args: tuple
    line: int
    column: int


def _fail(code, phase, node=None):
    raise PolicyError(code, phase, getattr(node, "line", None),
                      getattr(node, "column", None)) from None


def _check_metrics(nodes, depth, size, limits, phase, node=None):
    if nodes > limits.max_value_nodes:
        _fail("value_nodes_limit", phase, node)
    if depth > limits.max_value_depth:
        _fail("value_depth_limit", phase, node)
    if size > limits.max_value_bytes:
        _fail("value_bytes_limit", phase, node)


def _scalar(value, limits, phase, node=None):
    kind = type(value)
    if value is None:
        tag, size = "null", 4
    elif kind is bool:
        tag, size = "bool", 4 if value else 5
    elif kind is int or kind is float:
        if (kind is float and not math.isfinite(value)) or not -limits.max_abs_number <= value <= limits.max_abs_number:
            _fail("numeric_limit", phase, node)
        tag, size = "number", len(str(value))
    elif kind is str:
        if len(value) > limits.max_string_bytes:
            _fail("string_limit", phase, node)
        try:
            encoded = value.encode("utf-8")
        except UnicodeEncodeError:
            _fail("string_encoding", phase, node)
        if len(encoded) > limits.max_string_bytes:
            _fail("string_limit", phase, node)
        tag, size = "string", len(json.dumps(value, ensure_ascii=True))
    else:
        _fail("value_type", phase, node)
    _check_metrics(1, 1, size, limits, phase, node)
    return _Value(tag, value, 1, 1, size)


def _container(kind, children, limits, phase, node=None):
    """Consume incrementally; aggregate logical tree metrics, not distinct IDs."""
    result, seen = [], set()
    nodes, depth, size = 1, 1, 2
    _check_metrics(nodes, depth, size, limits, phase, node)
    for child in children:
        if len(result) >= limits.max_container_items:
            _fail("container_limit", phase, node)
        if kind == "dict":
            key, value = child
            if key.kind != "string":
                _fail("key_type", phase, node)
            if key.data in seen:
                _fail("duplicate_key", phase, node)
            seen.add(key.data)
            nodes += 1 + value.nodes
            depth = max(depth, 1 + value.depth, 2)
            size += key.size + 1 + value.size
            stored = (key.data, value)
        else:
            value, stored = child, child
            nodes += value.nodes
            depth = max(depth, 1 + value.depth)
            size += value.size
        size += bool(result)
        _check_metrics(nodes, depth, size, limits, phase, node)
        result.append(stored)
    return _Value(kind, tuple(result), nodes, depth, size)


def _input_value(value, limits):
    """Validate exact JSON builtins without invoking any user object hooks.

    Count every expanded occurrence *before* descending. Cycles and giant DAGs
    fail without first materializing their potentially exponential JSON trees.
    """
    active = set()
    visited = 0
    scalar_bytes = 0

    def visit(item, depth):
        nonlocal visited, scalar_bytes
        visited += 1
        if visited > limits.max_value_nodes:
            _fail("value_nodes_limit", "input")
        if depth > limits.max_value_depth:
            _fail("value_depth_limit", "input")
        kind = type(item)
        if kind is not dict and kind is not list:
            result = _scalar(item, limits, "input")
            scalar_bytes += result.size
            if scalar_bytes > limits.max_value_bytes:
                _fail("value_bytes_limit", "input")
            return result
        if len(item) > limits.max_container_items:
            _fail("container_limit", "input")
        ident = id(item)
        if ident in active:
            _fail("cycle", "input")
        active.add(ident)
        try:
            if kind is list:
                return _container("list", (visit(v, depth + 1) for v in item), limits, "input")
            def pairs():
                for key, val in item.items():
                    if type(key) is not str:
                        _fail("key_type", "input")
                    yield visit(key, depth + 1), visit(val, depth + 1)
            return _container("dict", pairs(), limits, "input")
        finally:
            active.remove(ident)

    return visit(value, 1)


def _json_output(value, charge=None):
    """Expand only an already-validated immutable value, optionally charging fuel."""
    if charge is not None:
        charge()
    if value.kind == "list":
        return [_json_output(item, charge) for item in value.data]
    if value.kind == "dict":
        result = {}
        for key, item in value.data:
            if charge is not None:
                charge()
            result[key] = _json_output(item, charge)
        return result
    return value.data


def normalize_policy_json(value, *, limits: PolicyLimits = _DEFAULT_LIMITS):
    """Return detached JSON using the kernel's incremental input bounds.

    Accepts any JSON root, not only dictionaries. Host adapters must apply their
    own root schema. Exact built-in type identity gates never compare an unknown
    type/metaclass. Validate expanded byte/node/depth bounds *before* materializing
    a detached JSON tree, including aliases, cycles and invalid Unicode.
    """
    if type(limits) is not PolicyLimits:
        _fail("limits_invalid", "config")
    limits.__post_init__()
    return _json_output(_input_value(value, limits))


_BINOPS = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*", ast.Div: "/",
           ast.FloorDiv: "//", ast.Mod: "%"}
_CMPOPS = {ast.Eq: "==", ast.NotEq: "!=", ast.Lt: "<", ast.LtE: "<=",
           ast.Gt: ">", ast.GtE: ">=", ast.In: "in", ast.NotIn: "not in"}
_UNARYOPS = {ast.UAdd: "+", ast.USub: "-", ast.Not: "not"}


class _Compiler:
    def __init__(self, limits):
        self.limits = limits

    def instruction(self, node, op, *args):
        return _Instruction(op, args, getattr(node, "lineno", 1),
                            getattr(node, "col_offset", 0))

    def reject(self, node, code="unsupported_syntax"):
        _fail(code, "compile", self.instruction(node, ""))

    def name(self, node, store=False):
        if type(node) is not ast.Name:
            self.reject(node)
        name = node.id
        if not _IDENTIFIER.fullmatch(name):
            self.reject(node, "invalid_identifier")
        if name in _BUILTINS or (store and name == "obs"):
            self.reject(node, "reserved_name")
        return name

    def call_args(self, node, low, high):
        if node.keywords or not low <= len(node.args) <= high:
            self.reject(node, "call_arguments")
        return tuple(self.expression(arg) for arg in node.args)

    def block(self, body):
        return tuple(self.statement(node) for node in body)

    def statement(self, node):
        kind = type(node)
        if kind is ast.Assign:
            if len(node.targets) != 1:
                self.reject(node)
            return self.instruction(node, "assign", self.name(node.targets[0], True),
                                    self.expression(node.value))
        if kind is ast.If:
            return self.instruction(node, "if", self.expression(node.test),
                                    self.block(node.body), self.block(node.orelse))
        if kind is ast.For:
            if node.orelse or node.type_comment:
                self.reject(node)
            iterator = node.iter
            if (type(iterator) is ast.Call and type(iterator.func) is ast.Name
                    and iterator.func.id == "range"):
                compiled = self.instruction(iterator, "range", self.call_args(iterator, 1, 3))
            else:
                compiled = self.expression(iterator)
            return self.instruction(node, "for", self.name(node.target, True),
                                    compiled, self.block(node.body))
        if kind is ast.Pass:
            return self.instruction(node, "pass")
        self.reject(node)

    def expression(self, node):
        kind = type(node)
        if kind is ast.Constant:
            location = self.instruction(node, "")
            value = _scalar(node.value, self.limits, "compile", location)
            return self.instruction(node, "literal", value)
        if kind is ast.Name:
            return self.instruction(node, "name", self.name(node))
        if kind is ast.List:
            if len(node.elts) > self.limits.max_container_items:
                self.reject(node, "container_limit")
            return self.instruction(node, "list", tuple(self.expression(v) for v in node.elts))
        if kind is ast.Dict:
            if len(node.keys) > self.limits.max_container_items:
                self.reject(node, "container_limit")
            if any(key is None for key in node.keys):
                self.reject(node)
            return self.instruction(node, "dict", tuple(
                (self.expression(k), self.expression(v)) for k, v in zip(node.keys, node.values)))
        if kind is ast.Subscript:
            return self.instruction(node, "index", self.expression(node.value),
                                    self.expression(node.slice))
        if kind is ast.BinOp and type(node.op) in _BINOPS:
            return self.instruction(node, "binary", _BINOPS[type(node.op)],
                                    self.expression(node.left), self.expression(node.right))
        if kind is ast.UnaryOp and type(node.op) in _UNARYOPS:
            return self.instruction(node, "unary", _UNARYOPS[type(node.op)],
                                    self.expression(node.operand))
        if kind is ast.BoolOp and type(node.op) in (ast.And, ast.Or):
            return self.instruction(node, "and" if type(node.op) is ast.And else "or",
                                    tuple(self.expression(v) for v in node.values))
        if kind is ast.Compare:
            if any(type(op) not in _CMPOPS for op in node.ops):
                self.reject(node)
            return self.instruction(node, "compare", self.expression(node.left), tuple(
                (_CMPOPS[type(op)], self.expression(rhs)) for op, rhs in zip(node.ops, node.comparators)))
        if kind is ast.IfExp:
            return self.instruction(node, "choose", self.expression(node.test),
                                    self.expression(node.body), self.expression(node.orelse))
        if kind is ast.Call and type(node.func) is ast.Name:
            name = node.func.id
            if name in ("len", "abs"):
                args = self.call_args(node, 1, 1)
            elif name in ("min", "max"):
                args = self.call_args(node, 1, self.limits.max_container_items)
            else:
                self.reject(node, "unsupported_call")
            return self.instruction(node, "call", name, args)
        self.reject(node)


@dataclass(frozen=True, slots=True)
class CompiledPolicy:
    """Immutable host artifact; obtain only from compile_policy, not serialized IR."""

    source_sha256: str
    limits: PolicyLimits
    _body: tuple[_Instruction, ...]
    language: str = LANGUAGE

    def run(self, obs: dict, memory: dict | None = None) -> PolicyResult:
        return run_policy(self, obs, memory)


@dataclass(frozen=True, slots=True)
class PolicyResult:
    """Detached JSON outputs. Mutating them cannot mutate a compiled policy."""

    action: dict
    memory: dict
    source_sha256: str
    fuel_used: int
    language: str = LANGUAGE


def compile_policy(source: str, *, limits: PolicyLimits = _DEFAULT_LIMITS) -> CompiledPolicy:
    """Parse the labelled subset into immutable data, never Python bytecode."""
    if type(limits) is not PolicyLimits:
        _fail("limits_invalid", "config")
    # Revalidate even frozen objects passed by trusted embedding code.
    limits.__post_init__()
    if type(source) is not str:
        _fail("source_type", "compile")
    if len(source) > limits.max_source_bytes:
        _fail("source_limit", "compile")
    try:
        encoded = source.encode("utf-8")
    except UnicodeEncodeError:
        _fail("source_encoding", "compile")
    if len(encoded) > limits.max_source_bytes:
        _fail("source_limit", "compile")
    try:
        tree = ast.parse(source, mode="exec")
    except (SyntaxError, ValueError):
        _fail("syntax_error", "compile")
    except (RecursionError, MemoryError):
        _fail("ast_limit", "compile")
    count, stack = 0, [(tree, 1)]
    while stack:
        node, depth = stack.pop()
        count += 1
        if count > limits.max_ast_nodes:
            _fail("ast_limit", "compile")
        if depth > limits.max_ast_depth:
            _fail("ast_depth_limit", "compile")
        stack.extend((child, depth + 1) for child in ast.iter_child_nodes(node))
    body = _Compiler(limits).block(tree.body)
    return CompiledPolicy(hashlib.sha256(encoded).hexdigest(), limits, body)


class _Machine:
    def __init__(self, program, obs, memory):
        self.limits = program.limits
        self.remaining = self.limits.fuel
        self.iterations = 0
        self.env = {"obs": _input_value(obs, self.limits),
                    "memory": _input_value(memory, self.limits)}
        if len(self.env) > self.limits.max_variables:
            _fail("variable_limit", "runtime")

    def charge(self, node=None, amount=1):
        if amount > self.remaining:
            _fail("fuel_exhausted", "runtime", node)
        self.remaining -= amount

    def scalar(self, value, node):
        return _scalar(value, self.limits, "runtime", node)

    def assign(self, name, value, node):
        if name not in self.env and len(self.env) >= self.limits.max_variables:
            _fail("variable_limit", "runtime", node)
        self.env[name] = value

    @staticmethod
    def truth(value):
        return bool(value.data)

    def block(self, instructions):
        for node in instructions:
            self.charge(node)
            if node.op == "assign":
                name, expr = node.args
                self.assign(name, self.expression(expr), node)
            elif node.op == "if":
                condition, yes, no = node.args
                self.block(yes if self.truth(self.expression(condition)) else no)
            elif node.op == "for":
                name, iterator, body = node.args
                for value in self.loop(iterator):
                    if self.iterations >= self.limits.max_loop_iterations:
                        _fail("loop_limit", "runtime", node)
                    self.iterations += 1
                    self.charge(node)
                    self.assign(name, value, node)
                    self.block(body)
            elif node.op != "pass":
                _fail("invalid_program", "runtime", node)

    def loop(self, node):
        if node.op == "range":
            self.charge(node)
            args = [self.expression(arg) for arg in node.args[0]]
            if any(v.kind != "number" or type(v.data) is not int for v in args):
                _fail("type_error", "runtime", node)
            numbers = [v.data for v in args]
            if len(numbers) == 3 and numbers[2] == 0:
                _fail("range_error", "runtime", node)
            sequence = range(*numbers)
            if len(sequence) > self.limits.max_loop_iterations:
                _fail("loop_limit", "runtime", node)
            return (self.scalar(v, node) for v in sequence)
        value = self.expression(node)
        if value.kind not in ("list", "dict", "string"):
            _fail("type_error", "runtime", node)
        if len(value.data) > self.limits.max_loop_iterations:
            _fail("loop_limit", "runtime", node)
        if value.kind == "list":
            return iter(value.data)
        if value.kind == "dict":
            return (self.scalar(k, node) for k, _ in value.data)
        return (self.scalar(k, node) for k in value.data)

    def same_key(self, left, right, node):
        self.charge(node, 1 + len(left) + len(right))
        return left == right

    def lookup(self, value, key, node):
        for candidate, result in value.data:
            if self.same_key(candidate, key, node):
                return result
        _fail("key_error", "runtime", node)

    def equal(self, left, right, node):
        self.charge(node)
        if left.kind != right.kind:
            return False
        if left.kind in ("list", "dict"):
            if len(left.data) != len(right.data):
                return False
            if left.kind == "list":
                return all(self.equal(a, b, node) for a, b in zip(left.data, right.data))
            for key, value in left.data:
                for candidate, other in right.data:
                    if self.same_key(key, candidate, node):
                        if not self.equal(value, other, node):
                            return False
                        break
                else:
                    return False
            return True
        if left.kind == "string":
            self.charge(node, len(left.data) + len(right.data))
        return left.data == right.data

    def compare(self, op, left, right, node):
        if op in ("==", "!="):
            result = self.equal(left, right, node)
            return result if op == "==" else not result
        if op in ("in", "not in"):
            if right.kind == "list":
                result = any(self.equal(left, v, node) for v in right.data)
            elif right.kind == "dict" and left.kind == "string":
                result = any(self.same_key(left.data, key, node) for key, _ in right.data)
            elif right.kind == "string" and left.kind == "string":
                self.charge(node, len(left.data) + len(right.data))
                result = left.data in right.data
            else:
                _fail("type_error", "runtime", node)
            return result if op == "in" else not result
        if left.kind != "number" or right.kind != "number":
            _fail("type_error", "runtime", node)
        a, b = left.data, right.data
        if op == "<":
            return a < b
        if op == "<=":
            return a <= b
        if op == ">":
            return a > b
        if op == ">=":
            return a >= b
        _fail("invalid_program", "runtime", node)

    def expression(self, node):
        self.charge(node)
        op, args = node.op, node.args
        if op == "literal":
            return args[0]
        if op == "name":
            if args[0] not in self.env:
                _fail("name_error", "runtime", node)
            return self.env[args[0]]
        if op == "list":
            return _container("list", (self.expression(v) for v in args[0]),
                              self.limits, "runtime", node)
        if op == "dict":
            return _container("dict", ((self.expression(k), self.expression(v)) for k, v in args[0]),
                              self.limits, "runtime", node)
        if op == "index":
            value, key = (self.expression(arg) for arg in args)
            if value.kind == "dict":
                if key.kind != "string":
                    _fail("key_type", "runtime", node)
                return self.lookup(value, key.data, node)
            if value.kind not in ("list", "string") or type(key.data) is not int:
                _fail("type_error", "runtime", node)
            if not -len(value.data) <= key.data < len(value.data):
                _fail("index_error", "runtime", node)
            result = value.data[key.data]
            return self.scalar(result, node) if value.kind == "string" else result
        if op == "binary":
            symbol, lhs, rhs = args
            left, right = self.expression(lhs), self.expression(rhs)
            if left.kind != "number" or right.kind != "number":
                _fail("type_error", "runtime", node)
            a, b = left.data, right.data
            if symbol in ("/", "//", "%") and b == 0:
                _fail("division_by_zero", "runtime", node)
            try:
                if symbol == "+":
                    value = a + b
                elif symbol == "-":
                    value = a - b
                elif symbol == "*":
                    value = a * b
                elif symbol == "/":
                    value = a / b
                elif symbol == "//":
                    value = a // b
                elif symbol == "%":
                    value = a % b
                else:
                    _fail("invalid_program", "runtime", node)
            except (OverflowError, ValueError):
                _fail("numeric_limit", "runtime", node)
            return self.scalar(value, node)
        if op == "unary":
            symbol, operand = args
            value = self.expression(operand)
            if symbol == "not":
                return self.scalar(not self.truth(value), node)
            if value.kind != "number":
                _fail("type_error", "runtime", node)
            return self.scalar(value.data if symbol == "+" else -value.data, node)
        if op in ("and", "or"):
            for expr in args[0]:
                result = self.expression(expr)
                if (op == "and" and not self.truth(result)) or (op == "or" and self.truth(result)):
                    break
            return result
        if op == "compare":
            left = self.expression(args[0])
            for symbol, rhs in args[1]:
                right = self.expression(rhs)
                if not self.compare(symbol, left, right, node):
                    return self.scalar(False, node)
                left = right
            return self.scalar(True, node)
        if op == "choose":
            condition, yes, no = args
            return self.expression(yes if self.truth(self.expression(condition)) else no)
        if op == "call":
            name, expressions = args
            values = [self.expression(expr) for expr in expressions]
            if name == "len":
                if values[0].kind not in ("string", "list", "dict"):
                    _fail("type_error", "runtime", node)
                return self.scalar(len(values[0].data), node)
            if name == "abs":
                if values[0].kind != "number":
                    _fail("type_error", "runtime", node)
                return self.scalar(abs(values[0].data), node)
            if name not in ("min", "max"):
                _fail("invalid_program", "runtime", node)
            if len(values) == 1 and values[0].kind == "list":
                values = values[0].data
            elif len(values) == 1:
                _fail("type_error", "runtime", node)
            if not values:
                _fail("empty_sequence", "runtime", node)
            result = values[0]
            for value in values:
                self.charge(node)
                if value.kind != "number":
                    _fail("type_error", "runtime", node)
                if ((name == "min" and value.data < result.data)
                        or (name == "max" and value.data > result.data)):
                    result = value
            return result
        _fail("invalid_program", "runtime", node)

    def output(self, value):
        return _json_output(value, self.charge)


def run_policy(program: CompiledPolicy, obs: dict, memory: dict | None = None) -> PolicyResult:
    """One pure decision. No action admission, retries, implicit memory or I/O.

    The trusted caller must supply its own allowlisted observation, maintain
    per-agent/per-episode memory, and submit the returned action through the
    original AgentView decision. Inputs and outputs are detached JSON trees.
    """
    if type(program) is not CompiledPolicy:
        _fail("invalid_program", "runtime")
    if type(obs) is not dict or (memory is not None and type(memory) is not dict):
        _fail("input_type", "input")
    machine = _Machine(program, obs, {} if memory is None else memory)
    machine.block(program._body)
    if "action" not in machine.env:
        _fail("missing_action", "output")
    action, memory_value = machine.env["action"], machine.env["memory"]
    if action.kind != "dict" or memory_value.kind != "dict":
        _fail("output_type", "output")
    action_json, memory_json = machine.output(action), machine.output(memory_value)
    return PolicyResult(action_json, memory_json, program.source_sha256,
                        program.limits.fuel - machine.remaining)
