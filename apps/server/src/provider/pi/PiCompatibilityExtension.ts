export const PI_COMPATIBILITY_EXTENSION_SOURCE = `
const text = (value, details) => ({ content: [{ type: "text", text: value }], details });

export default function t3PiCompatibility(pi) {
  pi.registerTool({
    name: "question",
    label: "Question",
    description: "Ask the user one question with selectable options.",
    parameters: {
      type: "object",
      properties: {
        question: { type: "string" },
        options: {
          type: "array",
          items: {
            type: "object",
            properties: { label: { type: "string" }, description: { type: "string" } },
            required: ["label"],
          },
        },
      },
      required: ["question", "options"],
    },
    async execute(_id, params, _signal, _update, ctx) {
      const labels = params.options.map((option) => option.label);
      const other = "Type something.";
      const selected = await ctx.ui.select(params.question, [...labels, other]);
      if (selected === undefined) return text("User cancelled the question", { answer: null });
      if (selected !== other) return text("User selected: " + selected, { answer: selected });
      const custom = await ctx.ui.input(params.question);
      return custom === undefined
        ? text("User cancelled the question", { answer: null })
        : text("User wrote: " + custom, { answer: custom, wasCustom: true });
    },
  });

  pi.registerTool({
    name: "questionnaire",
    label: "Questionnaire",
    description: "Ask the user one or more structured questions.",
    parameters: {
      type: "object",
      properties: {
        questions: {
          type: "array",
          items: {
            type: "object",
            properties: {
              id: { type: "string" },
              label: { type: "string" },
              prompt: { type: "string" },
              options: {
                type: "array",
                items: {
                  type: "object",
                  properties: {
                    value: { type: "string" },
                    label: { type: "string" },
                    description: { type: "string" },
                  },
                  required: ["value", "label"],
                },
              },
              allowOther: { type: "boolean" },
              multiSelect: { type: "boolean" },
            },
            required: ["id", "prompt", "options"],
          },
        },
      },
      required: ["questions"],
    },
    async execute(_id, params, _signal, _update, ctx) {
      const answers = [];
      for (const question of params.questions) {
        if (question.multiSelect) {
          const value = await ctx.ui.editor(question.prompt, "");
          if (value === undefined) return text("User cancelled the questionnaire", { answers, cancelled: true });
          answers.push({ id: question.id, value, label: value, wasCustom: true });
          continue;
        }
        const labels = question.options.map((option) => option.label);
        const other = "Type something.";
        const selected = await ctx.ui.select(question.prompt, question.allowOther === false ? labels : [...labels, other]);
        if (selected === undefined) return text("User cancelled the questionnaire", { answers, cancelled: true });
        if (selected === other) {
          const value = await ctx.ui.input(question.prompt);
          if (value === undefined) return text("User cancelled the questionnaire", { answers, cancelled: true });
          answers.push({ id: question.id, value, label: value, wasCustom: true });
          continue;
        }
        const option = question.options.find((candidate) => candidate.label === selected);
        answers.push({ id: question.id, value: option?.value ?? selected, label: selected, wasCustom: false });
      }
      return text(answers.map((answer) => answer.id + ": " + answer.label).join("\\n"), { answers, cancelled: false });
    },
  });
}
`;
