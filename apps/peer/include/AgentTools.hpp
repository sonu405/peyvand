#pragma once

#include <nlohmann/json.hpp>

#include <string>

class PeerApp;

namespace peyvand::agent {

//OpenAI-compatible function-calling tool definitions for PeerApp operations.
nlohmann::json toolSchemas();

//Execute one named tool call against PeerApp and return a JSON object result.
//Bad arguments and unknown tools return {"error": "..."} instead of throwing.
nlohmann::json executeTool(PeerApp& app, const std::string& name, const nlohmann::json& args);

} //namespace peyvand::agent
