// The same checker built for this machine, from the same release: what it says of the cases is what the engine is
// held to. native <folder of a case> <definitions>: each mistake of `main.luau` and of the modules beside it.
#include "Luau/BuiltinDefinitions.h"
#include "Luau/ConfigResolver.h"
#include "Luau/Error.h"
#include "Luau/ExperimentalFlags.h"
#include "Luau/FileResolver.h"
#include "Luau/Frontend.h"

#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>

static std::optional<std::string> read(const std::filesystem::path& path) {
    std::ifstream file(path, std::ios::binary);
    if (!file)
        return std::nullopt;
    std::stringstream text;
    text << file.rdbuf();
    return text.str();
}

struct Files : Luau::FileResolver {
    std::filesystem::path folder;

    std::optional<Luau::SourceCode> readSource(const Luau::ModuleName& name) override {
        auto text = read(folder / (name + ".luau"));
        if (!text)
            return std::nullopt;
        return Luau::SourceCode{*text, Luau::SourceCode::Module};
    }
    std::optional<Luau::ModuleInfo> resolveModule(const Luau::ModuleInfo*, Luau::AstExpr* node, const Luau::TypeCheckLimits&) override {
        if (auto* text = node->as<Luau::AstExprConstantString>())
            return Luau::ModuleInfo{std::string(text->value.data, text->value.size)};
        return std::nullopt;
    }
};

struct Strict : Luau::ConfigResolver {
    Luau::Config config;
    Strict() { config.mode = Luau::Mode::Strict; }
    const Luau::Config& getConfig(const Luau::ModuleName&, const Luau::TypeCheckLimits&) const override { return config; }
};

int main(int, char** argv) {
    for (Luau::FValue<bool>* flag = Luau::FValue<bool>::list; flag; flag = flag->next)
        if (strncmp(flag->name, "Luau", 4) == 0 && !Luau::isAnalysisFlagExperimental(flag->name))
            flag->value = true;
    Files files;
    files.folder = argv[1];
    Strict strict;
    Luau::Frontend frontend(Luau::SolverMode::New, &files, &strict);
    Luau::registerBuiltinGlobals(frontend, frontend.globals);
    auto loaded = frontend.loadDefinitionFile(frontend.globals, frontend.globals.globalScope, read(argv[2]).value(), "definitions", false, false);
    if (!loaded.success) {
        fprintf(stderr, "the definitions do not load\n");
        return 1;
    }
    frontend.check("main");
    std::set<std::string> beside;
    for (const auto& file : std::filesystem::directory_iterator(files.folder))
        if (file.path().extension() == ".luau" && file.path().stem() != "main")
            beside.insert(file.path().stem().string());
    std::vector<std::string> modules = {"main"};
    modules.insert(modules.end(), beside.begin(), beside.end());
    for (const std::string& module : modules)
        if (auto checked = frontend.getCheckResult(module, false))
            for (const Luau::TypeError& e : checked->errors)
                printf("%s:%u:%u: %s\n", module.c_str(), e.location.begin.line + 1, e.location.begin.column + 1,
                    Luau::toString(e, Luau::TypeErrorToStringOptions{&files}).c_str());
}
