"""Read-only Python AST extractor for gpu-sched-sim.

This program only parses source text from stdin with ast.parse(). It never
imports user modules, evaluates expressions, compiles bytecode, or executes
any submitted code.
"""

import ast
import base64
import json
import sys


def dotted_name(node):
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = dotted_name(node.value)
        return (prefix + "." + node.attr) if prefix else ""
    return ""


def simple_literal(node):
    if isinstance(node, ast.Constant):
        value = node.value
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float, str)):
            if isinstance(value, str) and len(value) > 128:
                return value[:128] + "..."
            return value
        return None
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        operand = simple_literal(node.operand)
        if isinstance(operand, (int, float)) and not isinstance(operand, bool):
            return -operand if isinstance(node.op, ast.USub) else operand
    if isinstance(node, (ast.Name, ast.Attribute)):
        name = dotted_name(node)
        return name[:128] if name else None
    return None


def add_site(items, seen, name, source_file, line):
    if not name or name in seen or len(items) >= 500:
        return
    seen.add(name)
    items.append({"name": name, "file": source_file, "line": line})


def main():
    request = json.load(sys.stdin)
    result = {"imports": [], "calls": [], "assignments": [], "errors": []}
    import_seen = set()
    call_seen = set()
    assignment_count = 0

    for file_entry in request.get("files", []):
        source_file = str(file_entry.get("path", ""))
        if not source_file.endswith(".py"):
            continue
        try:
            encoded = file_entry.get("content_base64", "")
            content = base64.b64decode(encoded).decode("utf-8")
            tree = ast.parse(content, filename=source_file)
        except Exception as exc:  # SyntaxError, UnicodeDecodeError, ValueError
            result["errors"].append({"file": source_file, "message": str(exc)[:300]})
            continue

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    add_site(result["imports"], import_seen, alias.name, source_file, node.lineno)
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                add_site(result["imports"], import_seen, module, source_file, node.lineno)
                for alias in node.names:
                    full = (module + "." + alias.name) if module else alias.name
                    add_site(result["imports"], import_seen, full, source_file, node.lineno)
            elif isinstance(node, ast.Call):
                add_site(result["calls"], call_seen, dotted_name(node.func), source_file, node.lineno)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                if assignment_count >= 2000:
                    continue
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                value = simple_literal(node.value)
                if value is None:
                    continue
                for target in targets:
                    if isinstance(target, ast.Name):
                        result["assignments"].append({
                            "name": target.id,
                            "value": value,
                            "file": source_file,
                            "line": node.lineno,
                        })
                        assignment_count += 1
                        if assignment_count >= 2000:
                            break

    json.dump(result, sys.stdout, ensure_ascii=True, separators=(",", ":"))


if __name__ == "__main__":
    main()
