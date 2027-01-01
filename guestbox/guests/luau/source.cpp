// The source of a script to the function that runs it, its walks given to the prelude.
//
// Luau walks a table by the places of its keys in memory, which depend on the addresses of those that
// are tables or functions. It does so by itself, without a call that a prelude could take over, so
// the values of each `for .. in` pass through the prelude's walk, in the tree Luau parsed.
#include "guest.h"
#include "Luau/BytecodeBuilder.h"
#include "Luau/Compiler.h"
#include "Luau/Parser.h"

using namespace Luau;

namespace {

/// The prelude's walk, by a name no source can write.
const char WALK[] = "(walk)";
/// What the prelude replaces, and the compiler would turn into instructions that never read it.
const char* const REPLACED[] = {"next", "pairs", "print", "setmetatable", "tostring", nullptr};

/// Whether a source of this script gave `ipairs` another meaning.
bool own_ipairs;

struct Refused {
    Location at;
    std::string why;
};

struct Writes : AstVisitor {
    void weakness(AstExpr* key) {
        AstExprConstantString* text = key ? key->as<AstExprConstantString>() : nullptr;
        if (text && std::string_view(text->value.data, text->value.size) == "__mode")
            weakness(key->location);
    }
    [[noreturn]] void weakness(const Location& at) {
        throw Refused{at, "a table with weak references loses its entries when memory is collected, at a moment no script can know"};
    }
    void written(AstExpr* to) {
        if (AstExprGlobal* global = to->as<AstExprGlobal>())
            own_ipairs = own_ipairs || global->name == "ipairs";
        else if (AstExprIndexName* named = to->as<AstExprIndexName>(); named && named->index == "__mode")
            weakness(named->indexLocation);
        else if (AstExprIndexExpr* indexed = to->as<AstExprIndexExpr>())
            weakness(indexed->index);
    }
    bool visit(AstStatAssign* node) override {
        for (AstExpr* to : node->vars)
            written(to);
        return true;
    }
    bool visit(AstStatFunction* node) override {
        written(node->name);
        return true;
    }
    bool visit(AstExprTable* node) override {
        for (const AstExprTable::Item& item : node->items)
            weakness(item.key);
        return true;
    }
};

struct Walks : AstVisitor {
    Allocator& allocator;
    AstName walk;
    Walks(Allocator& allocator, AstName walk) : allocator(allocator), walk(walk) {}

    bool visit(AstStatForIn* node) override {
        // `ipairs` has one order, and an instruction of its own.
        AstExprCall* call = node->values.size == 1 ? node->values.data[0]->as<AstExprCall>() : nullptr;
        AstExprGlobal* function = call ? call->func->as<AstExprGlobal>() : nullptr;
        if (function && function->name == "ipairs" && !own_ipairs)
            return true;
        const Location& at = node->values.data[0]->location;
        AstExpr** values = static_cast<AstExpr**>(allocator.allocate(sizeof(AstExpr*)));
        *values = allocator.alloc<AstExprCall>(
            at, allocator.alloc<AstExprGlobal>(at, walk), node->values, false, false, AstArray<AstTypeOrPack>{}, at);
        node->values = {values, 1};
        return true;
    }
};

// Once the script returns, no frame knows which return supplied the entry. At check time only,
// tell the prelude just before that return. Even a return using all 254 slots keeps its values.
// § cyfygr4fc@xr5qs
struct Returns : AstVisitor {
    Allocator& allocator;
    AstName returned;
    Returns(Allocator& allocator, AstName returned) : allocator(allocator), returned(returned) {}

    bool visit(AstExprFunction*) override {
        return false;
    }
    bool visit(AstStatBlock* block) override {
        const size_t n = block->body.size;
        if (!n || !block->body.data[n - 1]->is<AstStatReturn>())
            return true;
        AstStat* last = block->body.data[n - 1];
        const Location& at = last->location;
        AstExpr** line = static_cast<AstExpr**>(allocator.allocate(sizeof(AstExpr*)));
        *line = allocator.alloc<AstExprConstantNumber>(at, double(at.begin.line + 1));
        auto call = allocator.alloc<AstExprCall>(
            at, allocator.alloc<AstExprGlobal>(at, returned), AstArray<AstExpr*>{line, 1}, false, false, AstArray<AstTypeOrPack>{}, at);
        AstStat** body = static_cast<AstStat**>(allocator.allocate((n + 1) * sizeof(AstStat*)));
        for (size_t i = 0; i + 1 < n; ++i)
            body[i] = block->body.data[i];
        body[n - 1] = allocator.alloc<AstStatExpr>(at, call);
        body[n] = last;
        block->body = {body, n + 1};
        return true;
    }
};

std::string compiled(const char* at, size_t n, bool ours, bool check_entry) {
    Allocator allocator;
    AstNameTable names(allocator);
    ParseResult parsed = Parser::parse(at, n, names, allocator);
    if (!parsed.errors.empty())
        throw Refused{parsed.errors.front().getLocation(), parsed.errors.front().what()};
    if (!ours) {
        Writes writes;
        parsed.root->visit(&writes);
        Walks walks(allocator, names.getOrAdd(WALK));
        parsed.root->visit(&walks);
        if (check_entry) {
            Returns returns(allocator, names.getOrAdd("(returned)"));
            parsed.root->visit(&returns);
        }
    }
    CompileOptions options;
    options.debugLevel = ours ? 0 : 1;
    options.mutableGlobals = REPLACED;
    BytecodeBuilder bytecode;
    compileOrThrow(bytecode, parsed, names, options);
    return bytecode.getBytecode();
}
// § end cyfygr4fc

} // namespace

int push_source(lua_State* L, const char* name, const char* at, size_t n, bool ours, bool check_entry) {
    std::string code, why;
    int line = 0;
    try {
        code = compiled(at, n, ours, check_entry);
    } catch (const Refused& e) {
        why = e.why;
        line = int(e.at.begin.line) + 1;
    } catch (const CompileError& e) {
        why = e.what();
        line = int(e.getLocation().begin.line) + 1;
    }
    if (line > 0) {
        lua_pushlstring(L, why.data(), why.size());
        lua_pushinteger(L, line);
        return 2;
    }
    if (luau_load(L, ("=" + std::string(name)).c_str(), code.data(), code.size(), 0) != 0)
        die("the compiler and the machine of Luau do not agree");
    return 1;
}
