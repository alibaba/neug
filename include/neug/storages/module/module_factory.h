/** Copyright 2020 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * 	http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include "neug/utils/api.h"

#include "neug/storages/module/module.h"

namespace neug {

/**
 * @brief Singleton registry for Module implementations.
 *
 * Maps module_type strings to creator functions for type-erased
 * deserialization from checkpoint files. Use NEUG_REGISTER_MODULE macro
 * to register module types.
 */
class NEUG_API ModuleFactory {
 public:
  /// Creator function: returns a default-constructed Module instance.
  using Creator = std::function<std::unique_ptr<Module>()>;

  // Only fork() can copy registrations for a new snapshot.
  ModuleFactory(const ModuleFactory&) = delete;
  ModuleFactory& operator=(const ModuleFactory&) = delete;

  /**
   * @brief Access the active snapshot or process defaults during startup.
   */
  static ModuleFactory& instance();
  static std::shared_ptr<ModuleFactory> builtins();
  std::shared_ptr<ModuleFactory> fork() const;
  void seal() { sealed_ = true; }

  /**
   * @brief Register creator for module_type.
   */
  bool Register(const std::string& module_type, Creator creator);

  template <typename T>
  void Register() {
    Register(T::type_name(), [] { return std::make_unique<T>(); });
  }

  /**
   * @brief Create Module instance, or nullptr if not registered.
   */
  std::unique_ptr<Module> Create(const std::string& module_type) const;

 private:
  static ModuleFactory& defaults();
  ModuleFactory() = default;
  bool sealed_ = false;
  std::unordered_map<std::string, Creator> creators_;
};

/**
 * @brief Macro for automatic module registration at static initialization.
 *
 * Usage: Place REGISTER_MODULE(MyModule) in the source file after class
 * definition.
 *
 * On GCC/Clang we use __attribute__((constructor)) which runs the function
 * before main().  On MSVC this attribute is not supported, so we use a static
 * variable whose dynamic initializer performs the registration.  The comma-
 * expression returns 0 so the variable can be a plain int.
 */
#ifdef _WIN32
#define NEUG_REGISTER_MODULE(Class) \
  static int _register_##Class =    \
      (ModuleFactory::instance().Register<Class>(), 0);
#else
#define NEUG_REGISTER_MODULE(Class)                              \
  __attribute__((constructor)) static void _register_##Class() { \
    ModuleFactory::instance().Register<Class>();                 \
  }
#endif

/**
 * @brief Macro for registering template module instantiations.
 *
 * Usage: REGISTER_TEMPLATE_MODULE(Column, int32_t)
 * Works with types containing '::' (e.g. std::string_view) by using
 * __COUNTER__ for a stable, type-name-independent function identifier.
 */
#ifdef _WIN32
#define NEUG_REGISTER_TEMPLATE_MODULE_IMPL(TemplateClass, T, Counter) \
  static int _register_##TemplateClass##_##Counter =                  \
      (ModuleFactory::instance().Register<TemplateClass<T>>(), 0);
#else
#define NEUG_REGISTER_TEMPLATE_MODULE_IMPL(TemplateClass, T, Counter)      \
  __attribute__(                                                           \
      (constructor)) static void _register_##TemplateClass##_##Counter() { \
    ModuleFactory::instance().Register<TemplateClass<T>>();                \
  }
#endif

// Indirection layer: N is not adjacent to ##, so __COUNTER__ is fully expanded
// here before being passed to IMPL (where it would otherwise be pasted raw).
#define NEUG_REGISTER_TEMPLATE_MODULE_N(TemplateClass, T, N) \
  NEUG_REGISTER_TEMPLATE_MODULE_IMPL(TemplateClass, T, N)

#define NEUG_REGISTER_TEMPLATE_MODULE(TemplateClass, T) \
  NEUG_REGISTER_TEMPLATE_MODULE_N(TemplateClass, T, __COUNTER__)

}  // namespace neug
