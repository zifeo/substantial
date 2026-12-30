// Luau's own type checker as an engine: strict, with its new solver, and the flags of `luau-analyze`. It takes a
// script, its modules and the definitions of what its program gives it, and tells each mistake with its place.
#include "Luau/BuiltinDefinitions.h"
#include "Luau/ConfigResolver.h"
#include "Luau/Error.h"
#include "Luau/ExperimentalFlags.h"
#include "Luau/FileResolver.h"
#include "Luau/Frontend.h"
#include "Luau/Parser.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "guest.h"

#define EXPORT(name) extern "C" __attribute__((export_name(name)))
extern "C" void __wasm_call_ctors();

namespace {

char said[1024];
size_t said_n = 0;
lua_State* json;

/// A text put in a source at a place of its own, on one line.
struct Put {
    Luau::Position at;
    std::string text;
};

struct Source {
    std::string text;
    /// What was put in it, in its order.
    std::vector<Put> puts;

    /// The place in the source as its author wrote it.
    Luau::Position own(Luau::Position at) const {
        unsigned added = 0;
        for (const Put& put : puts) {
            if (put.at.line != at.line)
                continue;
            unsigned start = put.at.column + added, width = unsigned(put.text.size());
            if (at.column <= start)
                break;
            if (at.column < start + width)
                return put.at;
            added += width;
        }
        at.column -= added;
        return at;
    }
};

/// The text at `field` of the object on the top.
std::string field(const char* name) {
    lua_getfield(json, -1, name);
    size_t n = 0;
    const char* at = lua_type(json, -1) == LUA_TSTRING ? lua_tolstring(json, -1, &n) : "";
    std::string text(at, n);
    lua_pop(json, 1);
    return text;
}

/// What the script's name has before it here, as a module may have the same.
constexpr char SCRIPT[] = "\1";

struct Given : Luau::FileResolver {
    std::map<std::string, Source> sources;

    std::optional<Luau::SourceCode> readSource(const Luau::ModuleName& name) override {
        auto found = sources.find(name);
        if (found == sources.end())
            return std::nullopt;
        return Luau::SourceCode{found->second.text, Luau::SourceCode::Module};
    }
    std::optional<Luau::ModuleInfo> resolveModule(const Luau::ModuleInfo*, Luau::AstExpr* node, const Luau::TypeCheckLimits&) override {
        if (auto* text = node->as<Luau::AstExprConstantString>())
            return Luau::ModuleInfo{std::string(text->value.data, text->value.size)};
        return std::nullopt;
    }
    std::string getHumanReadableModuleName(const Luau::ModuleName& name) const override {
        return name.compare(0, 1, SCRIPT) == 0 ? name.substr(1) : name;
    }
};

struct Strict : Luau::ConfigResolver {
    Luau::Config config;
    Strict() { config.mode = Luau::Mode::Strict; }
    const Luau::Config& getConfig(const Luau::ModuleName&, const Luau::TypeCheckLimits&) const override { return config; }
};

constexpr const char* ABSENT[] = {"_G", "class", "gcinfo", "getfenv", "newproxy", "setfenv", "types"};

Given* given;
Luau::Frontend* frontend;

size_t offset(const std::string& text, Luau::Position at) {
    size_t from = 0;
    for (unsigned line = 0; line < at.line; line++)
        from = text.find('\n', from) + 1;
    return from + at.column;
}

struct Parsed {
    Luau::Allocator allocator;
    Luau::AstNameTable names{allocator};
    Luau::ParseResult result;

    explicit Parsed(const std::string& text) {
        Luau::ParseOptions options;
        options.captureComments = true;
        result = Luau::Parser::parse(text.data(), text.size(), names, allocator, options);
    }
};

/// The text as it is checked: a comment such as `--!nocheck`, by which its author would choose how, is a comment
/// as any other, with every place kept.
std::string strict(std::string text, const Parsed& parsed) {
    for (const Luau::HotComment& comment : parsed.result.hotcomments) {
        if (!comment.header)
            continue;
        size_t at = text.find('!', offset(text, comment.location.begin));
        if (at != std::string::npos)
            text[at] = ' ';
    }
    return text;
}

void add(std::string& out, const std::string& module, Luau::Position at, const std::string& message) {
    if (!out.empty())
        out += ',';
    out += "{\"module\":";
    add_text(out, module.data(), module.size());
    out += ",\"line\":" + std::to_string(at.line + 1) + ",\"column\":" + std::to_string(at.column + 1) + ",\"message\":";
    add_text(out, message.data(), message.size());
    out += '}';
}

/// What a source gives each of its names, and whether it uses `require` otherwise than on a name it writes.
struct Names : Luau::AstVisitor {
    std::map<Luau::AstLocal*, std::vector<Luau::AstExpr*>> locals;
    std::map<std::string, std::vector<Luau::AstExpr*>> globals;
    /// By the table and the name: `function M.main`, `M.main = `.
    std::map<std::pair<Luau::AstLocal*, std::string>, std::vector<Luau::AstExpr*>> fields;
    std::set<Luau::AstExpr*> imports;
    /// The names it imports.
    std::set<std::string> modules;
    bool aside = false;

    void gives(Luau::AstExpr* name, Luau::AstExpr* value) {
        if (auto* local = name->as<Luau::AstExprLocal>())
            locals[local->local].push_back(value);
        else if (auto* global = name->as<Luau::AstExprGlobal>())
            globals[global->name.value].push_back(value);
        else if (auto* field = name->as<Luau::AstExprIndexName>())
            keeps(field->expr, field->index.value, value);
        else if (auto* field = name->as<Luau::AstExprIndexExpr>())
            if (auto* key = field->index->as<Luau::AstExprConstantString>())
                keeps(field->expr, std::string(key->value.data, key->value.size), value);
    }
    void keeps(Luau::AstExpr* table, const std::string& name, Luau::AstExpr* value) {
        if (auto* local = table->as<Luau::AstExprLocal>())
            fields[{local->local, name}].push_back(value);
    }
    bool visit(Luau::AstStatLocal* node) override {
        for (size_t i = 0; i < node->vars.size && i < node->values.size; i++)
            locals[node->vars.data[i]].push_back(node->values.data[i]);
        return true;
    }
    bool visit(Luau::AstStatLocalFunction* node) override {
        locals[node->name].push_back(node->func);
        return true;
    }
    bool visit(Luau::AstStatFunction* node) override {
        // One written with `:` takes its table first, and not what its program gives.
        if (!node->func->self)
            gives(node->name, node->func);
        return true;
    }
    bool visit(Luau::AstStatAssign* node) override {
        for (size_t i = 0; i < node->vars.size && i < node->values.size; i++)
            gives(node->vars.data[i], node->values.data[i]);
        return true;
    }
    bool visit(Luau::AstExprCall* node) override {
        auto* global = node->func->as<Luau::AstExprGlobal>();
        auto* name = node->args.size ? node->args.data[0]->as<Luau::AstExprConstantString>() : nullptr;
        if (global && global->name == "require" && name) {
            imports.insert(global);
            modules.insert(std::string(name->value.data, name->value.size));
        }
        return true;
    }
    bool visit(Luau::AstExprGlobal* node) override {
        aside |= node->name == "require" && !imports.count(node);
        return true;
    }
};

/// The functions that a value may be.
struct Functions {
    const Names& names;
    std::set<Luau::AstExprFunction*> found;
    std::set<Luau::AstExpr*> seen;

    bool all(const std::vector<Luau::AstExpr*>& values) {
        bool known = !values.empty();
        for (Luau::AstExpr* value : values)
            known &= follow(value);
        return known;
    }
    /// What a table of the script has under `name`, given in its braces or after.
    std::vector<Luau::AstExpr*> of_table(Luau::AstLocal* table, const char* name) {
        std::vector<Luau::AstExpr*> values;
        if (auto given = names.fields.find({table, name}); given != names.fields.end())
            values = given->second;
        if (auto made = names.locals.find(table); made != names.locals.end())
            for (Luau::AstExpr* value : made->second)
                if (auto* braces = value->as<Luau::AstExprTable>())
                    if (auto record = braces->getRecord(name))
                        values.push_back(*record);
        return values;
    }
    /// Whether each is found, and not known by its type alone.
    bool follow(Luau::AstExpr* value) {
        if (!seen.insert(value).second)
            return true;
        if (auto* function = value->as<Luau::AstExprFunction>()) {
            found.insert(function);
            return true;
        }
        if (auto* group = value->as<Luau::AstExprGroup>())
            return follow(group->expr);
        if (auto* either = value->as<Luau::AstExprIfElse>())
            return follow(either->trueExpr) & follow(either->falseExpr);
        if (auto* both = value->as<Luau::AstExprBinary>()) {
            if (both->op == Luau::AstExprBinary::Or)
                return follow(both->left) & follow(both->right);
            return both->op != Luau::AstExprBinary::And || follow(both->right);
        }
        if (auto* local = value->as<Luau::AstExprLocal>()) {
            auto values = names.locals.find(local->local);
            return !local->local->annotation && values != names.locals.end() && all(values->second);
        }
        if (auto* global = value->as<Luau::AstExprGlobal>()) {
            auto values = names.globals.find(global->name.value);
            return values != names.globals.end() && all(values->second);
        }
        if (auto* field = value->as<Luau::AstExprIndexName>())
            if (auto* table = field->expr->as<Luau::AstExprLocal>())
                return !table->local->annotation && all(of_table(table->local, field->index.value));
        return false;
    }
};

/// Adds `text` to what a script finds, and what is wrong with it to `out`.
void define(const std::string& text, const char* name, std::string& out) {
    auto loaded = frontend->loadDefinitionFile(frontend->globals, frontend->globals.globalScope, text, name, false, false);
    if (loaded.success)
        return;
    for (const Luau::ParseError& e : loaded.parseResult.errors)
        add(out, name, e.getLocation().begin, e.getMessage());
    if (loaded.module)
        for (const Luau::TypeError& e : loaded.module->errors)
            add(out, name, e.location.begin, Luau::toString(e, Luau::TypeErrorToStringOptions{given}));
    if (out.empty())
        add(out, name, {0, 0}, "they do not load");
}

/// Adds the mistakes of the module of `key` to `out`, none where the script does not import it. They are asked by
/// module, for Luau leaves some without the name of theirs.
void tell(const std::string& key, const Source& source, std::string& out) {
    std::optional<Luau::CheckResult> checked = frontend->getCheckResult(key, false);
    if (!checked)
        return;
    for (const Luau::TypeError& e : checked->errors)
        add(out, given->getHumanReadableModuleName(key), source.own(e.location.begin), Luau::toString(e, Luau::TypeErrorToStringOptions{given}));
}

/// The type of the entry, whose parts take the names that begin with `named`.
struct Entry {
    std::string named;
    size_t parameters = 0;

    std::string parameter(size_t i) const { return named + "_" + std::to_string(i + 1); }

    void define_as(const std::string& type, std::string& wrong) {
        const std::string alias = "type Entry = ";
        Parsed parsed(alias + type);
        auto* statement = parsed.result.errors.empty() ? parsed.result.root->body.data[0]->as<Luau::AstStatTypeAlias>() : nullptr;
        auto* function = statement ? statement->type->as<Luau::AstTypeFunction>() : nullptr;
        if (!function || parsed.result.root->body.size != 1)
            return add(wrong, "entry", {0, 0}, "it is not the type of a function: " + type);
        if (function->generics.size || function->genericPacks.size)
            return add(wrong, "entry", {0, 0}, "a program calls its entry with types it knows, and not generic ones: " + type);
        std::string text = "declare function " + named + "(f: " + type + "): " + type + "\n";
        const std::string whole = alias + type;
        for (Luau::AstType* parameter : function->argTypes.types) {
            size_t from = offset(whole, parameter->location.begin), to = offset(whole, parameter->location.end);
            text += "export type " + this->parameter(parameters++) + " = " + whole.substr(from, to - from) + "\n";
        }
        define(text, "entry", wrong);
    }

    /// Has the script's value checked as what its program calls, each parameter without a type given that of the entry.
    /// Gives that value where it may be another than the functions found.
    Luau::AstExpr* puts(const Parsed& parsed, const Names& names, const std::string& name, Source& script, std::string& mistakes) const {
        auto body = parsed.result.root->body;
        auto* last = body.size ? body.data[body.size - 1]->as<Luau::AstStatReturn>() : nullptr;
        if (!last || last->list.size != 1) {
            add(mistakes, name, parsed.result.root->location.end, "the script returns no single value, where its program calls a function");
            return nullptr;
        }
        Luau::AstExpr* value = last->list.data[0];
        Functions functions{names, {}, {}};
        bool found = functions.follow(value);
        script.puts.push_back({value->location.begin, named + "("});
        script.puts.push_back({value->location.end, ")"});
        for (Luau::AstExprFunction* function : functions.found)
            for (size_t i = 0; i < function->args.size && i < parameters; i++)
                if (!function->args.data[i]->annotation)
                    script.puts.push_back({function->args.data[i]->location.end, ": " + parameter(i)});
        std::stable_sort(script.puts.begin(), script.puts.end(), [](const Put& a, const Put& b) { return a.at < b.at; });
        for (auto put = script.puts.rbegin(); put != script.puts.rend(); ++put)
            script.text.insert(offset(script.text, put->at), put->text);
        return found ? nullptr : value;
    }

    /// Whether the check knows the type of the value that `puts` had it look at.
    static bool known(const std::string& key) {
        const auto& body = frontend->getSourceModule(key)->root->body;
        auto* called = body.data[body.size - 1]->as<Luau::AstStatReturn>()->list.data[0]->as<Luau::AstExprCall>();
        Luau::AstExpr* value = called->args.data[0];
        Luau::ModulePtr module = frontend->moduleResolver.getModule(key);
        const Luau::TypeId* one = module->astTypes.find(value);
        // What a call gives is several values, the first of which its program calls.
        const Luau::TypePackId* several = module->astTypePacks.find(value);
        std::optional<Luau::TypeId> type = one ? std::optional(*one) : several ? Luau::first(*several) : std::nullopt;
        if (!type)
            return false;
        Luau::TypeId is = Luau::follow(*type);
        return !Luau::get<Luau::AnyType>(is) && !Luau::get<Luau::UnknownType>(is) && !Luau::get<Luau::ErrorType>(is);
    }
};

std::string check() {
    std::string name = field("name"), definitions = field("definitions"), entry = field("entry"), wrong, mistakes;
    lua_getfield(json, -1, "entry");
    bool has_entry = lua_type(json, -1) == LUA_TSTRING;
    lua_pop(json, 1);
    std::string source = field("source");
    Parsed parsed(source);
    Names names;
    parsed.result.root->visit(&names);
    std::map<std::string, Names> others;
    std::string written = source + definitions;
    lua_getfield(json, -1, "modules");
    if (lua_istable(json, -1)) {
        for (lua_pushnil(json); lua_next(json, -2); lua_pop(json, 1)) {
            size_t n = 0;
            const char* at = lua_tolstring(json, -1, &n);
            std::string text(at ? at : "", n);
            Parsed module(text);
            module.result.root->visit(&others[lua_tostring(json, -2)]);
            written += text;
            given->sources[lua_tostring(json, -2)] = {strict(text, module), {}};
        }
    }
    lua_pop(json, 1);

    define(definitions, "definitions", wrong);
    Entry called{"__entry"};
    while (written.find(called.named) != std::string::npos)
        called.named += '_';
    if (has_entry)
        called.define_as(entry, wrong);
    if (!wrong.empty())
        return "{\"definitions\":[" + wrong + "]}";

    Source script{strict(source, parsed), {}};
    Luau::AstExpr* returned = nullptr;
    if (has_entry && parsed.result.errors.empty())
        returned = called.puts(parsed, names, name, script, mistakes);
    // What the script imports, by the modules it imports too.
    bool aside = names.aside;
    std::set<std::string> reached = names.modules;
    std::vector<std::string> left(reached.begin(), reached.end());
    while (!left.empty()) {
        auto other = others.find(left.back());
        left.pop_back();
        if (other == others.end())
            continue;
        aside |= other->second.aside;
        for (const std::string& next : other->second.modules)
            if (reached.insert(next).second)
                left.push_back(next);
    }
    const std::string key = SCRIPT + name;
    std::vector<std::string> modules;
    for (const auto& [module, _] : given->sources)
        modules.push_back(module);
    given->sources[key] = script;

    Luau::FrontendOptions options = frontend->options;
    options.retainFullTypeGraphs = returned != nullptr;
    std::vector<std::string> gave_up = frontend->check(key, options).timeoutHits;
    if (returned && !Entry::known(key))
        add(mistakes, name, returned->location.begin,
            "the type of what the script returns is not known, so it is not checked: return a function of the script, or give its type with `::`");
    tell(key, script, mistakes);
    for (const std::string& module : modules) {
        // One imported by a name that is not written there is checked with the rest: it may be any.
        if (aside)
            for (const std::string& late : frontend->check(module).timeoutHits)
                gave_up.push_back(late);
        tell(module, given->sources[module], mistakes);
    }
    if (!gave_up.empty())
        die("the checker gave up on " + given->getHumanReadableModuleName(gave_up[0]));
    return "{\"mistakes\":[" + mistakes + "]}";
}

} // namespace

void die(const std::string& why) {
    said_n = std::min(why.size(), sizeof said);
    memcpy(said, why.data(), said_n);
    __builtin_trap();
}

EXPORT("wizer-initialize") void guest_init() {
    __wasm_call_ctors();
    // As `luau-analyze` sets them.
    for (Luau::FValue<bool>* flag = Luau::FValue<bool>::list; flag; flag = flag->next)
        if (strncmp(flag->name, "Luau", 4) == 0 && !Luau::isAnalysisFlagExperimental(flag->name))
            flag->value = true;
    json = luaL_newstate();
    lua_newtable(json);
    objects = lua_ref(json, -1);
    lua_settop(json, 0);
    given = new Given;
    frontend = new Luau::Frontend(Luau::SolverMode::New, given, new Strict);
    Luau::registerBuiltinGlobals(*frontend, frontend->globals);
    // Those of Luau's that its engine beside does not give a script.
    for (const char* name : ABSENT)
        frontend->globals.globalScope->bindings.erase(frontend->globals.globalNames.names->getOrAdd(name));
}

EXPORT("guest_alloc") void* guest_alloc(size_t n) {
    return malloc(n ? n : 1);
}
EXPORT("guest_free") void guest_free(void* at, size_t) {
    free(at);
}
EXPORT("guest_panic") uint64_t guest_panic() {
    return uint64_t(uintptr_t(said)) << 32 | said_n;
}

EXPORT("guest_types") uint64_t guest_types(const char* at, size_t n) {
    push_json(json, at, n);
    std::string gave;
    try {
        gave = check();
    } catch (const std::exception& e) {
        die(std::string("the checker gave up: ") + e.what());
    }
    lua_settop(json, 0);
    char* out = static_cast<char*>(malloc(gave.size()));
    memcpy(out, gave.data(), gave.size());
    return uint64_t(uintptr_t(out)) << 32 | gave.size();
}
