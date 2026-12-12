package np.abhyas

import com.google.gson.Gson
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk=[34])
class AnswersTest {
    @Test fun recomputeWorkedAnswers() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            Gson().fromJson(it,Bank::class.java)
        }
        // Independent calculations for representative generators, including all eight variants.
        for (n in 3..10) {
            fun answer(key:String)=bank.cards.single{it.id=="$key-${n-3}"}.answers.first().text
            fun validate(key:String,expected:Int)=assertEquals(key,expected,answer(key).toDouble().toInt())
            validate("1.1-series",6*n/(2+4))
            validate("1.2-load",(4*n)*(4*n)/(4*n))
            assertEquals(-(12+n),answer("2.1-complement").toInt(2)-256)
            validate("3.1-loop",(1..n).sum())
            val array=intArrayOf(2,n,12)
            array[1]+=array[2]
            validate("3.2-pointer",array[1])
            validate("4.1-pipe",20+n-1)
            validate("5.3-prefix",(1 shl n)-2)
            validate("5.2-parity",(1..16).first{r-> (1 shl r)>=(1 shl n)-n-1+r+1})
            validate("7.1-postfix",(n+2)*4)
            validate("7.2-path",minOf(n+5,n+2))
            validate("9.2-minimax",maxOf(minOf(n,n+5),minOf(n+3,n+1)))
            validate("7.2-hash",((14*n-2)%13+2)%13)
            validate("9.3-bayes",100*n/(n+(25-n)))
            validate("10.2-npv",165*n*10/11-100*n)
            validate("10.2-depreciation",(1000*n*n+2000-2000)/n)
            validate("10.3-cpm",maxOf(n,n+2)+3)
            validate("10.3-pert",(n+4*(n+1)+n+8)/6)
        }
    }
}
