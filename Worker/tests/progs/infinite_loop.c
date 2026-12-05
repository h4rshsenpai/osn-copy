/* Burns CPU forever. Expect: Wall-clock timeout exceeded. */
int main(void)
{
    volatile unsigned long x = 0;
    for (;;)
        x++;
}
