  const sealed = duration != null && end != null && Number.isFinite(end);
  return <div className="task-chat-answer-footer-slot" data-testid="task-chat-answer-footer-slot">
    {sealed ? <TaskChatAnswerFooter key={answer.id} answerId={answer.id} runId={runId}
      placedWithAnswer state={answerEndState({ duration })} duration={duration}
      at={end} timestamp={answer.timestamp} copyText={answer.text} /> : null}
  </div>;
