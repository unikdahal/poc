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
    @Test fun recomputeChallengeKeys() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            Gson().fromJson(it,Bank::class.java)
        }
        val questions=bank.cards.filter{it.kind=="Challenge"}.associateBy{it.topic}
        fun key(t:String)=questions.getValue(t).answers.first().text
        fun check(t:String,expected:Number) {
            val number=Regex("""-?[0-9]+(?:[.][0-9]+)?""").find(key(t).replace(",","").replace('−','-'))!!
            assertEquals(t,expected.toDouble(),number.value.toDouble(),0.005)
        }
        check("1.1",18.0/(3+6/2)/2)
        check("1.2",(12-8)*(12-8)/4)
        check("1.3",3*200*5*0.6)
        check("1.4",(9-2*0.7)/2)
        check("1.6",minOf(6,2*(1+12/4)))
        assertEquals((0x6000+4096-1).toString(16).uppercase()+"H",key("2.5"))
        check("4.1",(3+5)*1e6/2e9*1000)
        check("4.2",(9*3+43)/10)
        check("4.3",120.0/(30+90/6))
        check("4.4",1400/(50*0.2+5*0.8))
        check("5.1",2*(1500*8/6000+1))
        val hostBits=(1..8).first{(1 shl it)-2>=30}
        val broadcast=77 or ((1 shl hostBits)-1)
        assertEquals("/${32-hostBits} and 192.168.8.$broadcast",key("5.3"))
        check("5.4",(minOf(10,16)-6)/2)
        check("6.4",((5*3+3)/4)*4*3)
        assertEquals("(${2-(4-2)}, ${2+(6-2)})",key("6.5"))
        assertEquals("(${4/2+3}, ${6/2-1}, ${2/2+2})",key("6.6"))
        val counts=listOf(2,0,3)
        assertEquals("${counts.sumOf{maxOf(1,it)}} and ${counts.sum()}",key("7.3"))
        check("7.6",(5 shl 12)+(9000 and 4095))
        check("9.1",maxOf(5.0,0.6*12-0.4*2))
        check("9.6",4*maxOf(0,-2)-maxOf(0,3)+2)
        check("10.2",11000/1.1+12100/1.21-20000)
        check("10.3",2+3+5+1)
        check("10.4",80000*(0.25-0.05))
    }

    @Test fun recomputeWorkedAnswers() {
        val bank=RuntimeEnvironment.getApplication().assets.open("bank.json").bufferedReader().use {
            Gson().fromJson(it,Bank::class.java)
        }
        // Recompute every variant of the 24 application methods.
        for(i in 0 until 12) {
            val n=4+i
            val a=3+i%4
            val b=5+2*(i/4)
            fun value(key:String)=bank.cards.single{it.id=="$key-$i"}.answers.first().text
            fun check(key:String,result:Number)=assertEquals(key,result.toDouble(),value(key).toDouble(),1e-9)
            check("1.1-delta",1.0/(1.0/(3*n)+1.0/(6*n)))
            check("1.2-phasor",100*n*n*3*n/(9*n*n+16*n*n))
            check("1.3-alternator",2*a*600*b/120)
            check("1.6-powerdb",10*kotlin.math.log10(listOf(10.0,100.0,1000.0)[i%3])+n)
            check("2.1-signed",-(1 shl n))
            check("2.3-divisor",(1..n).fold((1 shl n)*a){v,_->v/2})
            check("2.5-serial",1200*n/(1+8+1+2))
            check("3.1-matrix",(n+b)/2)
            check("3.2-stride",n+2-2)
            check("3.6-generic",(2*n+1)/2)
            check("4.1-runtime",n*1e6*a*1000/2e9)
            check("4.2-mapping",Integer.numberOfTrailingZeros((1 shl (n+6))/(1 shl a)))
            check("5.3-subnetcount",65536/(1 shl (16-n)))
            check("5.4-bdp",8*n*1e6*0.04/8000)
            check("6.1-subset",1 shl n)
            check("6.5-window",100+400*(10+n-10)/20)
            check("7.1-height",31-Integer.numberOfLeadingZeros((1 shl n)-1))
            check("7.2-edges",(1 until n).sum())
            check("7.3-join",(1..n).sumOf{3L})
            check("7.6-blocks",kotlin.math.ceil((4096*n+73)/4096.0))
            check("8.3-cyclomatic",3*n-(2*n+1)+2)
            assertEquals("($n/20, ${n+3}/20)",value("9.5-fuzzy"))
            check("9.6-weights",(n+1)*3+(3+1)*2)
            check("10.3-variance",(2+6*n-2)*(2+6*n-2)/36)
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
