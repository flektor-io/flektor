/**
 * Runs the work of a session and always closes it. The error of the work wins because it is the one
 * that decides what to do next. A close error that would hide it is reported instead of thrown.
 */
export async function runThenClose<T>(
  session: { close(): Promise<void> },
  work: () => Promise<T>,
): Promise<T> {
  let result: T;
  try {
    result = await work();
  } catch (error) {
    await session.close().catch((closeError: unknown) => {
      console.error('close also failed:', closeError);
    });
    throw error;
  }
  await session.close();
  return result;
}
