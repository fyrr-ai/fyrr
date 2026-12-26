{
  version: 2,
  name: "fyrr",
  displayName: "fyrr",
  registry: {
    fyrr: {
      type: "server",
      title: .title,
      description: .description,
      image: .packages[0].identifier,
      longLived: true,
      disableNetwork: true,
      command: [.packages[0].packageArguments[].value],
      volumes: ["{{fyrr.folder}}:/data:ro"],
      config: [{
        name: "fyrr",
        description: "Choose the folder to search.",
        type: "object",
        properties: {
          folder: {
            type: "string",
            description: (.packages[0].runtimeArguments[].variables.folder // empty).description
          }
        },
        required: ["folder"]
      }]
    }
  }
}
