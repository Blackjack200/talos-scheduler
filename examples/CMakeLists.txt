#-------------------------------------------------------------------
# Examples
#-------------------------------------------------------------------

add_executable(simple_pipeline simple_pipeline.cpp)

target_link_libraries(simple_pipeline
    PRIVATE
        talos::scheduler
)

# Set output directory
set_target_properties(simple_pipeline PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)

# Install examples (optional)
install(TARGETS simple_pipeline
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}/examples
)
